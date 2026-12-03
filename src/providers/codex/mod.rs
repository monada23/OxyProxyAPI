//! Native Codex executor. Ported from CLIProxyAPI (MIT), revision 1c0d1cd5.
mod auth;
mod prepare;
mod streaming;
mod tokens;
mod websocket;
pub use tokens::count_input_tokens;
use std::{collections::{BTreeMap,HashMap},sync::{Arc,Mutex},time::Duration};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap,Method,StatusCode};
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;
use crate::{core::{CredentialSnapshot,ExecutionError,ExecutionRequest,ExecutionResponse,PreparedExecution,PreparedRequest,RequestContext},registry::catalog::Catalogs,runtime::credentials::{Credentials,RefreshJournal},transport::{Transport,TransportError,TransportProfile,ProxyConfig,ConnectionPool}};
const CODEX_OAUTH_TOKEN_URL:&str="https://auth.openai.com/oauth/token";
const SIWC_OAUTH_TOKEN_URL:&str="https://auth.openai.com/api/accounts/oauth/token";
const CODEX_CLIENT_ID:&str="app_EMoamEEZ73f0CkXaXp7hrann";
const CODEX_USER_AGENT:&str="codex-tui/0.154.0 (Mac OS 26.5.2; arm64) iTerm.app/3.6.11 (codex-tui; 0.154.0)";
const CODEX_WS_BETA:&str="responses_websockets=2026-02-06";
#[derive(Clone,Debug)]
pub struct PreparedState{pub http_request:PreparedRequest}
pub struct CodexProvider{
 transport:Arc<Transport>,credentials:Option<Arc<Credentials>>,refresh_journal:Option<Arc<RefreshJournal>>,config:Arc<Value>,catalogs:Arc<Catalogs>,
 refresh_gates:Mutex<HashMap<Arc<str>,Arc<AsyncMutex<()>>>>,
 sessions:Mutex<HashMap<Arc<str>,Arc<websocket::Session>>>,
}
impl CodexProvider{
 pub fn new(transport:Arc<Transport>,credentials:Option<Arc<Credentials>>,refresh_journal:Option<Arc<RefreshJournal>>,config:Arc<Value>,catalogs:Arc<Catalogs>)->Self{Self{transport,credentials,refresh_journal,config,catalogs,refresh_gates:Mutex::new(HashMap::new()),sessions:Mutex::new(HashMap::new())}}
 pub async fn execute(&self,prepared:PreparedExecution,credential:Arc<CredentialSnapshot>,context:Arc<RequestContext>,cancel:CancellationToken)->Result<ExecutionResponse,ExecutionError>{
  if cancel.is_cancelled(){return Err(cancelled())}
  if prepared.operation.as_ref()=="count_tokens"{return tokens::execute(prepared)}
  let websocket=context.target_format.as_ref()=="codex-websocket"||prepared.metadata.get("downstream_websocket")==Some(&Value::Bool(true));
  if websocket&&auth::websockets_enabled(&credential)&&!prepared.request.url.path().ends_with("/compact"){return self.execute_websocket(prepared,credential,context,cancel).await}
  if prepared.metadata.get("required_upstream_websocket")==Some(&Value::Bool(true)){return Err(request_error(StatusCode::CONFLICT,"upstream websocket replay requires full context"))}
  self.execute_http(prepared,credential,cancel).await
 }
 async fn execute_http(&self,prepared:PreparedExecution,credential:Arc<CredentialSnapshot>,cancel:CancellationToken)->Result<ExecutionResponse,ExecutionError>{
  let request=crate::transport::request_from_prepared(&prepared.request,TransportProfile::Chrome133,proxy(&prepared.request,&credential),ConnectionPool::Credential(credential.id.clone()),vec!["Host".into(),"Connection".into(),"Content-Length".into()]);
  let mut response=tokio::select!{biased;_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request)=>r.map_err(transport_error)?};
  if prepared.request.headers.get(http::header::CONTENT_ENCODING).is_some_and(|v|v=="zstd")&&matches!(response.status,StatusCode::BAD_REQUEST|StatusCode::UNSUPPORTED_MEDIA_TYPE){
   if let Some(crate::providers::PreparedState::Codex(state))=prepared.state.as_ref(){let plain=crate::transport::request_from_prepared(&state.http_request,TransportProfile::Chrome133,proxy(&state.http_request,&credential),ConnectionPool::Credential(credential.id.clone()),vec!["Host".into(),"Connection".into(),"Content-Length".into()]);drop(response);response=tokio::select!{_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(plain)=>r.map_err(transport_error)?};}
  }
  if !response.status.is_success(){let status=response.status;let headers=response.headers;let body=collect(response.body,&cancel).await?;return Err(upstream_error(status,headers,body))}
  streaming::response(prepared,response,cancel).await
 }
 pub async fn http_request(&self,mut request:PreparedRequest,credential:Arc<CredentialSnapshot>,cancel:CancellationToken)->Result<ExecutionResponse,ExecutionError>{
  let alpha=request.url.scheme()=="https"&&request.url.host_str()==Some("chatgpt.com")&&request.url.path()=="/backend-api/codex/alpha/search";
  let siwc=auth::use_siwc_for_request(&credential,&request.headers)&&!alpha;let token=auth::active_token(&credential,siwc);auth::validate_token(&credential,&request.headers,token,alpha)?;auth::authorize(&mut request.headers,token)?;auth::custom_headers(&mut request.headers,&credential,None)?;
  if request.body.starts_with(&[0x28,0xb5,0x2f,0xfd]){request.headers.insert(http::header::CONTENT_ENCODING,http::HeaderValue::from_static("zstd"));}else{request.headers.remove(http::header::CONTENT_ENCODING);}
  let transport=crate::transport::request_from_prepared(&request,TransportProfile::Chrome133,proxy(&request,&credential),ConnectionPool::Credential(credential.id.clone()),vec![]);
  let response=tokio::select!{_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(transport)=>r.map_err(transport_error)?};
  Ok(ExecutionResponse{status:response.status,headers:response.headers,body:streaming::cancel_body(response.body,cancel),incomplete:false,metadata:BTreeMap::new()})
 }
}
fn proxy(request:&PreparedRequest,credential:&CredentialSnapshot)->ProxyConfig{match request.proxy_override.as_deref(){Some("")|Some("none")|Some("direct")=>ProxyConfig::Direct,Some(value)=>ProxyConfig::Explicit(Arc::from(value)),None if credential.proxy_url.is_empty()=>ProxyConfig::Inherit,None if matches!(credential.proxy_url.as_ref(),"none"|"direct")=>ProxyConfig::Direct,None=>ProxyConfig::Explicit(credential.proxy_url.clone())}}
async fn collect(body:Body,cancel:&CancellationToken)->Result<Bytes,ExecutionError>{use http_body_util::BodyExt;tokio::select!{_ = cancel.cancelled()=>Err(cancelled()),r=body.collect()=>r.map(|v|v.to_bytes()).map_err(|e|request_error(StatusCode::BAD_GATEWAY,e.to_string()))}}
fn request_error(status:StatusCode,message:impl Into<String>)->ExecutionError{let message=message.into();ExecutionError{status,body:Bytes::from(message.clone()),message,headers:HeaderMap::new(),retry_after:None,request_scoped:true,stream_truncated:false,transient_rate_limit:status==StatusCode::TOO_MANY_REQUESTS,accepted:false}}
fn cancelled()->ExecutionError{request_error(StatusCode::REQUEST_TIMEOUT,"request cancelled")}
fn upstream_error(status:StatusCode,headers:HeaderMap,body:Bytes)->ExecutionError{let message=String::from_utf8_lossy(&body).into_owned();let retry_after=headers.get(http::header::RETRY_AFTER).and_then(|v|v.to_str().ok()).and_then(|v|v.parse::<u64>().ok()).map(Duration::from_secs);ExecutionError{status,body,message,headers,retry_after,request_scoped:false,stream_truncated:false,transient_rate_limit:status==StatusCode::TOO_MANY_REQUESTS,accepted:false}}
fn transport_error(error:TransportError)->ExecutionError{let mut error=request_error(StatusCode::BAD_GATEWAY,error.to_string());error.request_scoped=false;error}
pub fn request_from_value(model:&str,payload:Bytes,source_format:Arc<str>,response_format:Arc<str>,streaming:bool)->ExecutionRequest{ExecutionRequest{model:Arc::from(model),original_payload:payload.clone(),payload,source_format,response_format,stream:streaming,operation:Arc::from("generate"),method:Method::POST,path:Arc::from("/v1/responses"),headers:HeaderMap::new(),query:Vec::new(),metadata:BTreeMap::new(),proxy_override:None}}
pub fn response_to_body(response:ExecutionResponse)->Body{response.body}
pub fn set_websocket_headers(headers:&mut HeaderMap,session_id:Option<&str>){headers.insert("openai-beta",http::HeaderValue::from_static(CODEX_WS_BETA));if let Some(id)=session_id.and_then(|v|http::HeaderValue::from_str(v).ok()){headers.insert("session_id",id);}}
pub fn siwc_enabled(credential:&CredentialSnapshot)->bool{auth::use_siwc(credential)}
pub fn raw_metadata(credential:&CredentialSnapshot)->Value{Value::Object(credential.metadata.clone().into_iter().collect())}
