// Gemini, native Interactions, Vertex and AI Studio executors.
use std::{collections::{BTreeMap,HashMap},sync::{Arc,Mutex},time::{Duration,Instant,SystemTime,UNIX_EPOCH}};
use axum::body::Body;
use bytes::{Bytes,BytesMut};
use futures_util::{StreamExt,stream};
use http::{HeaderMap,HeaderName,HeaderValue,Method,StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value,json};
use tokio_util::sync::CancellationToken;
use crate::{
    core::{CredentialSnapshot,ExecutionError,ExecutionRequest,ExecutionResponse,PreparedExecution,PreparedRequest,RequestContext},
    registry::catalog::Catalogs,
    runtime::{credentials::Credentials,wsrelay::{self,Manager}},
    transport::{ConnectionPool,ProxyConfig,Transport,TransportProfile,TransportRequest},
    translate::{common::{payload::{self,PayloadInput},summary,thinking,thinking_pipeline::{self,ThinkingInput}},gemini,interactions},
};

const GEMINI_BASE:&str="https://generativelanguage.googleapis.com";
const CLOUD_PLATFORM_SCOPE:&str="https://www.googleapis.com/auth/cloud-platform";
const GOOGLE_TOKEN_URL:&str="https://oauth2.googleapis.com/token";

pub struct GeminiProvider {
    transport:Arc<Transport>,
    credentials:Option<Arc<Credentials>>,
    config:Arc<Value>,
    catalogs:Arc<Catalogs>,
    relay:Option<Arc<Manager>>,
    service_tokens:Mutex<HashMap<Arc<str>,(u64,Instant,String)>>,
}
enum GeminiStreamState{Gemini(gemini::ResponseState),Interactions(interactions::ResponseState)}
impl GeminiStreamState{
    fn translate(&mut self,source:&str,model:&str,original:Bytes,translated:Bytes,frame:Bytes,context:&RequestContext)->Result<Vec<Bytes>,ExecutionError>{match self{Self::Gemini(state)=>gemini::translate_response(source,model,original,translated,frame,state,context,None),Self::Interactions(state)=>interactions::translate_response(source,model,original,translated,frame,state,context,None)}}
    fn terminal(&self)->bool{match self{Self::Gemini(state)=>state.terminal,Self::Interactions(state)=>state.terminal}}
    fn mark_terminal(&mut self){match self{Self::Gemini(state)=>state.terminal=true,Self::Interactions(state)=>state.terminal=true}}
}
impl GeminiProvider {
    pub fn new(transport:Arc<Transport>,credentials:Option<Arc<Credentials>>,config:Arc<Value>,catalogs:Arc<Catalogs>)->Self{Self{transport,credentials,config,catalogs,relay:None,service_tokens:Mutex::new(HashMap::new())}}
    pub fn with_wsrelay(mut self,relay:Arc<Manager>)->Self{self.relay=Some(relay);self}
    pub async fn prepare(&self,request:ExecutionRequest,credential:Arc<CredentialSnapshot>,context:Arc<RequestContext>,cancel:CancellationToken)->Result<PreparedExecution,ExecutionError>{
        cancelled(&cancel)?;
        let source=request.source_format.as_ref();
        let provider=credential.provider.as_ref();
        let count=request.operation.as_ref()=="count_tokens";
        let streaming=request.stream&&!count;
        let model=thinking::parse_suffix(&request.model).model.to_owned();
        let native_interactions=!count&&(provider=="gemini-interactions"||(provider=="vertex"&&vertex_interactions_enabled(&credential)));
        let target=if native_interactions{"interactions"}else{"gemini"};
        let catalog_channel=if provider=="aistudio"{"aistudio"}else if provider=="vertex"{"vertex"}else{"gemini"};
        let info=self.catalogs.lookup_in(&model,catalog_channel);
        let (translated,baseline)=if target=="interactions"{
            let translated=interactions::translate_request(source,&model,request.payload.clone(),streaming,&context,info.as_deref())?;
            let baseline=if request.original_payload==request.payload{translated.body.clone()}else{interactions::translate_request(source,&model,request.original_payload.clone(),streaming,&context,info.as_deref())?.body};
            (translated,baseline)
        }else{
            let translated=gemini::translate_request(source,&model,request.payload.clone(),streaming,&context,info.as_deref())?;
            let baseline=if request.original_payload==request.payload{translated.body.clone()}else{gemini::translate_request(source,&model,request.original_payload.clone(),streaming,&context,info.as_deref())?.body};
            (translated,baseline)
        };
        let mut body:Value=serde_json::from_slice(&translated.body).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?;
        if !body.is_object(){return Err(failure(StatusCode::BAD_REQUEST,"Gemini request must be an object"));}
        let current_source:Value=serde_json::from_slice(&request.payload).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?;
        thinking_pipeline::apply(&mut body,ThinkingInput{model:&request.model,source_format:source,target_format:target,provider,model_info:info.as_deref(),source:Some(&current_source),summary:summary::extract(&current_source,source,false),configuration_updates_changed:translated.configuration_updates_changed}).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?;
        body["model"]=json!(model);
        if count {for key in ["tools","generationConfig","generation_config","safetySettings","safety_settings"]{if let Some(object)=body.as_object_mut(){object.remove(key);}}}
        let baseline_value:Value=serde_json::from_slice(&baseline).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?;
        payload::apply(&mut body,PayloadInput{config:&self.config,model:&model,requested_model:&context.requested_model,source_model_ids:&[request.model.as_ref()],protocol:target,source_protocol:source,target_executor:provider,root:"",original:Some(&baseline_value),request_path:&request.path,headers:&request.headers,credential:Some(&credential),catalogs:&self.catalogs,tracked_paths:&[]});
        let tier=body.get("service_tier").or_else(||body.get("speed")).and_then(Value::as_str).unwrap_or("").to_owned();
        let upstream_model=body.get("model").and_then(Value::as_str).unwrap_or(&model).to_owned();
        let action=if count{"countTokens"}else if upstream_model.to_lowercase().contains("imagen"){"predict"}else if streaming&&target=="gemini"{"streamGenerateContent"}else{"generateContent"};
        let body_bytes=Bytes::from(serde_json::to_vec(&body).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?);
        let url=if provider=="vertex"{self.vertex_url(&credential,&upstream_model,action,native_interactions,streaming)?}else if target=="interactions"{let base=base_url(&credential,GEMINI_BASE);url::Url::parse(&format!("{base}/v1beta/interactions")).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?}else{let base=base_url(&credential,GEMINI_BASE);let mut url=url::Url::parse(&format!("{base}/v1beta/models/{}:{action}",path_model(&upstream_model))).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?;if streaming{url.query_pairs_mut().append_pair("alt","sse");}else if let Some(alt)=request.metadata.get("alt").and_then(Value::as_str).filter(|v|!v.is_empty()){url.query_pairs_mut().append_pair("$alt",alt);}url};
        let mut headers=request.headers.clone();headers.insert(http::header::CONTENT_TYPE,HeaderValue::from_static("application/json"));headers.entry(http::header::ACCEPT).or_insert(HeaderValue::from_static(if streaming{"text/event-stream"}else{"application/json"}));
        apply_custom_headers(&mut headers,&credential,&request.headers)?;
        if provider!="aistudio"{
            if provider=="vertex"&&vertex_api_key(&credential).is_empty(){let token=self.vertex_access_token(&credential,cancel.clone()).await?;headers.insert(http::header::AUTHORIZATION,HeaderValue::from_str(&format!("Bearer {token}")).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?);headers.remove("x-goog-api-key");}
            else if provider=="vertex"{headers.insert("x-goog-api-key",HeaderValue::from_str(vertex_api_key(&credential)).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?);headers.remove(http::header::AUTHORIZATION);}
            else if let Some(key)=credential.attributes.get("api_key").filter(|s|!s.is_empty()){headers.insert("x-goog-api-key",HeaderValue::from_str(key).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?);}
        }
        let response_format=request.response_format;
        let original_payload=request.original_payload;
        let operation=request.operation;
        let proxy_override=request.proxy_override;
        let prepared_request=PreparedRequest{method:Method::POST,url,headers,body:body_bytes,proxy_override};
        Ok(PreparedExecution{request:prepared_request,upstream_model:Arc::from(upstream_model),service_tier:Arc::from(tier),operation,source_format:response_format,target_format:Arc::from(target),stream:streaming,original_payload,translated_payload:translated.body,observation:None,state:None,metadata:BTreeMap::new()})
    }
    pub async fn execute(&self,prepared:PreparedExecution,credential:Arc<CredentialSnapshot>,context:Arc<RequestContext>,cancel:CancellationToken)->Result<ExecutionResponse,ExecutionError>{
        cancelled(&cancel)?;
        let is_relay=credential.provider.as_ref()=="aistudio";
        let (status,headers,body)=if is_relay{self.execute_relay(&prepared,&credential,cancel.clone()).await?}else{let response=tokio::select!{biased;_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request_transport(&prepared.request,&credential))=>r.map_err(transport_error)?};(response.status,response.headers,response.body)};
        if !status.is_success(){return Err(upstream_error(status,headers,collect(body,cancel.clone()).await?));}
        if let Some(obs)=&prepared.observation{obs.mark_accepted();}
        let bytes=collect(body,cancel).await?;
        if prepared.operation.as_ref()=="count_tokens"{let value:Value=serde_json::from_slice(&bytes).map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))?;let count=value.get("totalTokens").or_else(||value.get("total_tokens")).and_then(Value::as_i64).unwrap_or(0);let out=if prepared.target_format.as_ref()=="interactions"{interactions::translate_count(&prepared.source_format,count,bytes)}else{gemini::translate_count(&prepared.source_format,count,bytes)};return Ok(ExecutionResponse{status,headers,body:Body::from(out),incomplete:false,metadata:BTreeMap::new()});}
        let out=if prepared.target_format.as_ref()=="interactions"{interactions::translate_nonstream(prepared.source_format.as_ref(),prepared.upstream_model.as_ref(),prepared.original_payload.clone(),prepared.translated_payload.clone(),bytes,&context,None)?}else{gemini::translate_nonstream(prepared.source_format.as_ref(),prepared.upstream_model.as_ref(),prepared.original_payload.clone(),prepared.translated_payload.clone(),bytes,&context,None)?};
        if let Some(obs)=&prepared.observation{if let Ok(value)=serde_json::from_slice::<Value>(&out){if let Some(detail)=crate::usage::parse_provider(credential.provider.as_ref(),&value){obs.replace_primary_detail(detail);}}obs.mark_terminal();}
        Ok(ExecutionResponse{status,headers,body:Body::from(out),incomplete:false,metadata:BTreeMap::new()})
    }
    async fn execute_relay(&self,prepared:&PreparedExecution,credential:&CredentialSnapshot,cancel:CancellationToken)->Result<(StatusCode,HeaderMap,Body),ExecutionError>{
        let relay=self.relay.as_ref().ok_or_else(||failure(StatusCode::SERVICE_UNAVAILABLE,"AI Studio websocket relay is unavailable"))?;
        let request=wsrelay::HTTPRequest{method:prepared.request.method.to_string(),url:prepared.request.url.to_string(),headers:prepared.request.headers.clone(),body:prepared.request.body.clone()};
        if prepared.stream{
            let mut events=relay.stream(&credential.id,request,cancel.clone()).await.map_err(relay_error)?;
            let first=tokio::select!{_ = cancel.cancelled()=>return Err(cancelled()),item=events.recv()=>item};
            let Some(first)=first else{return Err(failure(StatusCode::BAD_GATEWAY,"AI Studio relay stream closed before response"));};
            if first.kind=="error"{return Err(first.error.map(relay_error).unwrap_or_else(||failure(StatusCode::BAD_GATEWAY,"AI Studio relay failed")));}
            let status=if first.status.is_success(){first.status}else{StatusCode::OK};let headers=first.headers.clone();let bytes=first.payload.clone();
            let body_stream=stream::unfold((events,Some(bytes),cancel),|(mut events,first,cancel)|async move{if let Some(bytes)=first{return Some((Ok::<Bytes,std::io::Error>(bytes),(events,None,cancel)));}tokio::select!{_ = cancel.cancelled()=>None,item=events.recv()=>item.map(|event|{if let Some(error)=event.error{return(Err(std::io::Error::other(error)),(events,None,cancel));}(Ok(event.payload),(events,None,cancel))})}});
            return Ok((status,headers,Body::from_stream(body_stream)));
        }
        let response=relay.non_stream(&credential.id,request,cancel).await.map_err(|err|{if let Some(response)=err.response{upstream_error(response.status,response.headers,response.body)}else{relay_error(err.error)})?;
        let body=if response.body.is_empty(){response.stream_body}else{response.body};
        Ok((response.status,response.headers,Body::from(body)))
    }
    pub async fn http_request(&self,mut request:PreparedRequest,credential:Arc<CredentialSnapshot>,cancel:CancellationToken)->Result<ExecutionResponse,ExecutionError>{
        apply_custom_headers(&mut request.headers,&credential,&HeaderMap::new())?;
        if credential.provider.as_ref()=="aistudio"{let relay=self.relay.as_ref().ok_or_else(||failure(StatusCode::SERVICE_UNAVAILABLE,"AI Studio websocket relay is unavailable"))?;let result=relay.non_stream(&credential.id,wsrelay::HTTPRequest{method:request.method.to_string(),url:request.url.to_string(),headers:request.headers,body:request.body},cancel).await.map_err(|e|e.response.map(|r|upstream_error(r.status,r.headers,r.body)).unwrap_or_else(||relay_error(e.error)))?;return Ok(ExecutionResponse{status:result.status,headers:result.headers,body:Body::from(if result.body.is_empty(){result.stream_body}else{result.body}),incomplete:false,metadata:BTreeMap::new()});}
        let outbound=request_transport(&request,&credential);let response=tokio::select!{_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(outbound)=>r.map_err(transport_error)?};Ok(ExecutionResponse{status:response.status,headers:response.headers,body:cancel_body(response.body,cancel),incomplete:false,metadata:BTreeMap::new()})
    }
    pub async fn refresh(&self,credential:Arc<CredentialSnapshot>,_cancel:CancellationToken)->Result<Arc<CredentialSnapshot>,ExecutionError>{Ok(credential)}
    fn vertex_url(&self,credential:&CredentialSnapshot,model:&str,action:&str,interactions:bool,streaming:bool)->Result<url::Url,ExecutionError>{
        let attrs=&credential.attributes;
        let api_base=attrs.get("base_url").map(String::as_str).unwrap_or("").trim_end_matches('/');
        let api_key=vertex_api_key(credential);
        let mut url=if !api_key.is_empty(){let base=if api_base.is_empty(){"https://aiplatform.googleapis.com"}else{api_base};let mut prefix=base.to_owned();if prefix.contains("/publishers/"){prefix=format!("{prefix}/{model}:{action}");}else{if !prefix.rsplit('/').next().is_some_and(|part|part.starts_with('v')&&part[1..].bytes().all(|b|b.is_ascii_digit())){prefix.push_str("/v1");}prefix=format!("{prefix}/publishers/google/models/{model}:{action}");}url::Url::parse(&prefix).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?}
        else{let project=metadata_text(credential,"project_id").or_else(||metadata_text(credential,"project")).ok_or_else(||failure(StatusCode::UNAUTHORIZED,"vertex executor: missing project_id in credentials"))?;let location=metadata_text(credential,"location").unwrap_or("global");let base=if api_base.is_empty(){vertex_base_url(location)}else{api_base.to_owned()};let suffix=if interactions{format!("/v1/projects/{project}/locations/{location}/interactions")}else{format!("/v1/projects/{project}/locations/{location}/publishers/google/models/{model}:{action}")};url::Url::parse(&format!("{}{suffix}",base.trim_end_matches('/'))).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?};
        if streaming{url.query_pairs_mut().append_pair("alt","sse");}Ok(url)
    }
    async fn vertex_access_token(&self,credential:&CredentialSnapshot,cancel:CancellationToken)->Result<String,ExecutionError>{
        if let Some(token)=credential.metadata.get("access_token").and_then(Value::as_str).filter(|s|!s.is_empty()){return Ok(token.to_owned());}
        let now=Instant::now();if let Some((version,until,token))=self.service_tokens.lock().unwrap_or_else(|p|p.into_inner()).get(&credential.id).cloned(){if version==credential.credential_version&&until>now+Duration::from_secs(60){return Ok(token);}}
        let service=credential.metadata.get("service_account").and_then(Value::as_object).ok_or_else(||failure(StatusCode::UNAUTHORIZED,"vertex executor: missing service_account in credentials"))?;
        let email=service.get("client_email").and_then(Value::as_str).filter(|s|!s.is_empty()).ok_or_else(||failure(StatusCode::UNAUTHORIZED,"vertex executor: service account omitted client_email"))?;
        let private_key=service.get("private_key").and_then(Value::as_str).ok_or_else(||failure(StatusCode::UNAUTHORIZED,"vertex executor: service account omitted private_key"))?.replace("\\n","\n");
        let now_epoch=SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?.as_secs();
        let token_uri=service.get("token_uri").and_then(Value::as_str).filter(|s|!s.is_empty()).unwrap_or(GOOGLE_TOKEN_URL);
        let header=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims=serde_json::to_vec(&json!({"iss":email,"scope":CLOUD_PLATFORM_SCOPE,"aud":token_uri,"iat":now_epoch,"exp":now_epoch+3600})).map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?;
        let claims=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims);let signing_input=format!("{header}.{claims}");
        let key=btls::pkey::PKey::private_key_from_pem(private_key.trim().as_bytes()).map_err(|e|failure(StatusCode::UNAUTHORIZED,format!("vertex executor: invalid service-account private key: {e}")))?;
        let mut signer=btls::sign::Signer::new(btls::hash::MessageDigest::sha256(),&key).map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?;signer.set_rsa_padding(btls::rsa::Padding::PKCS1).map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?;signer.update(signing_input.as_bytes()).map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?;let signature=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signer.sign_to_vec().map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?);
        let assertion=format!("{signing_input}.{signature}");let mut form=url::form_urlencoded::Serializer::new(String::new());form.append_pair("grant_type","urn:ietf:params:oauth:grant-type:jwt-bearer").append_pair("assertion",&assertion);
        let mut headers=HeaderMap::new();headers.insert(http::header::CONTENT_TYPE,HeaderValue::from_static("application/x-www-form-urlencoded"));let url=url::Url::parse(token_uri).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?;
        let request=TransportRequest{method:Method::POST,uri:url.as_str().parse().map_err(|e:http::uri::InvalidUri|failure(StatusCode::BAD_REQUEST,e.to_string()))?,headers,ordered_headers:vec![],body:Bytes::from(form.finish()),profile:TransportProfile::Standard,proxy:proxy_config(None,credential,&self.config),tls:None,pool:ConnectionPool::Credential(credential.id.clone()),timeout:Some(Duration::from_secs(30))};
        let response=tokio::select!{_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request)=>r.map_err(transport_error)?};let status=response.status;let headers=response.headers;let body=collect(response.body,cancel).await?;if !status.is_success(){return Err(upstream_error(status,headers,body));}let value:Value=serde_json::from_slice(&body).map_err(|e|failure(StatusCode::BAD_GATEWAY,format!("invalid Vertex token response: {e}")))?;let token=value["access_token"].as_str().filter(|s|!s.is_empty()).ok_or_else(||failure(StatusCode::BAD_GATEWAY,"Vertex OAuth response omitted access_token"))?;let expires=value["expires_in"].as_u64().unwrap_or(3600);self.service_tokens.lock().unwrap_or_else(|p|p.into_inner()).insert(credential.id.clone(),(credential.credential_version,Instant::now()+Duration::from_secs(expires),token.to_owned()));Ok(token.to_owned())
    }
}
fn request_operation(operation:&str,action:&str)->Arc<str>{Arc::from(if operation=="count_tokens"{"count_tokens"}else if action=="predict"{"images"}else{operation})}
fn request_transport(request:&PreparedRequest,credential:&CredentialSnapshot)->TransportRequest{TransportRequest{method:request.method.clone(),uri:request.url.as_str().parse().expect("prepared URL is valid"),headers:request.headers.clone(),ordered_headers:Vec::new(),body:request.body.clone(),profile:TransportProfile::Standard,proxy:proxy_config(request.proxy_override.as_deref(),credential,&Value::Null),tls:None,pool:ConnectionPool::Credential(credential.id.clone()),timeout:None}}
fn proxy_config(override_proxy:Option<&str>,credential:&CredentialSnapshot,config:&Value)->ProxyConfig{if let Some(value)=override_proxy{return if matches!(value,""|"none"|"direct"){ProxyConfig::Direct}else{ProxyConfig::Explicit(Arc::from(value))};}if !credential.proxy_url.is_empty(){return if matches!(credential.proxy_url.as_ref(),"none"|"direct"){ProxyConfig::Direct}else{ProxyConfig::Explicit(credential.proxy_url.clone())};}if let Some(value)=config.get("proxy-url").and_then(Value::as_str).filter(|s|!s.is_empty()){if matches!(value,"none"|"direct"){ProxyConfig::Direct}else{return ProxyConfig::Explicit(Arc::from(value));}}ProxyConfig::Inherit}
fn base_url(credential:&CredentialSnapshot,default:&str)->String{credential.attributes.get("base_url").or_else(||credential.metadata.get("base_url").and_then(Value::as_str).map(|s|Box::leak(s.to_owned().into_boxed_str()) as &str)).map(|s|s.trim().trim_end_matches('/').to_owned()).filter(|s|!s.is_empty()).unwrap_or_else(||default.into())}
fn vertex_base_url(location:&str)->String{let loc=if location.is_empty(){"global"}else{location};match loc.to_ascii_lowercase().as_str(){"global"=>"https://aiplatform.googleapis.com".into(),"us"|"eu"=>format!("https://aiplatform.{}.rep.googleapis.com",loc.to_ascii_lowercase()),_=>format!("https://{loc}-aiplatform.googleapis.com")}}
fn path_model(model:&str)->String{model.strip_prefix("gemini/").unwrap_or(model).to_owned()}
fn vertex_api_key(credential:&CredentialSnapshot)->&str{credential.attributes.get("api_key").map(String::as_str).filter(|s|!s.is_empty()).or_else(||credential.metadata.get("access_token").and_then(Value::as_str)).unwrap_or("")}
fn metadata_text<'a>(credential:&'a CredentialSnapshot,key:&str)->Option<&'a str>{credential.metadata.get(key).and_then(Value::as_str).filter(|s|!s.trim().is_empty())}
fn apply_custom_headers(headers:&mut HeaderMap,credential:&CredentialSnapshot,incoming:&HeaderMap)->Result<(),ExecutionError>{for(key,value)in &credential.attributes{let Some(name)=key.strip_prefix("header:").map(str::trim).filter(|s|!s.is_empty())else{continue};let value=if let Some(name)=value.strip_prefix('$'){incoming.get(name).cloned()}else{Some(HeaderValue::from_str(value).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?)};if let Some(value)=value{headers.insert(HeaderName::try_from(name).map_err(|e|failure(StatusCode::BAD_REQUEST,e.to_string()))?,value);}}Ok(())}
fn collect(body:Body,cancel:CancellationToken)->impl std::future::Future<Output=Result<Bytes,ExecutionError>>{async move{tokio::select!{_ = cancel.cancelled()=>Err(cancelled()),bytes=body.collect()=>bytes.map(|v|v.to_bytes()).map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))}}}
fn cancelled()->ExecutionError{failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")}
fn failure(status:StatusCode,message:impl Into<String>)->ExecutionError{let message=message.into();ExecutionError{status,body:Bytes::from(message.clone()),message,headers:HeaderMap::new(),retry_after:None,request_scoped:true,stream_truncated:false,transient_rate_limit:status==StatusCode::TOO_MANY_REQUESTS,accepted:false}}
fn transport_error(error:crate::transport::TransportError)->ExecutionError{let mut error=failure(StatusCode::BAD_GATEWAY,error.to_string());error.request_scoped=false;error}
fn upstream_error(status:StatusCode,headers:HeaderMap,body:Bytes)->ExecutionError{let message=String::from_utf8_lossy(&body).into_owned();let retry_after=headers.get(http::header::RETRY_AFTER).and_then(|v|v.to_str().ok()).and_then(|v|v.parse::<u64>().ok()).map(Duration::from_secs);ExecutionError{status,message,body,headers,retry_after,request_scoped:false,stream_truncated:false,transient_rate_limit:status==StatusCode::TOO_MANY_REQUESTS,accepted:false}}
fn relay_error(error:wsrelay::RelayError)->ExecutionError{let mut error=failure(StatusCode::BAD_GATEWAY,error.to_string());error.request_scoped=false;error}
fn cancel_body(body:Body,cancel:CancellationToken)->Body{Body::from_stream(stream::unfold((body.into_data_stream(),cancel),|(mut input,cancel)|async move{tokio::select!{_ = cancel.cancelled()=>None,next=input.next()=>next.map(|item|(item,(input,cancel)))}}))}
