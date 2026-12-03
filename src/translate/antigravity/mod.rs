// Antigravity v1internal request envelope and response conversion.
use bytes::Bytes;
use serde_json::{Value, json};
use crate::{core::{ExecutionError,RequestContext},registry::ModelInfo,translate::TranslatedRequest};

pub const ANTIGRAVITY:&str="antigravity";

#[derive(Clone,Copy,Debug,Eq,PartialEq)]
pub enum Pair{Claude,Codex,Gemini,Interactions,OpenAiChat,OpenAiResponses,Antigravity}
impl Pair{
    pub fn from_format(source:&str,target:&str)->Option<Self>{if target!=ANTIGRAVITY{return None;}match source{"claude"=>Some(Self::Claude),"codex"|"openai-response"=>Some(Self::Codex),"gemini"=>Some(Self::Gemini),"interactions"=>Some(Self::Interactions),"openai"=>Some(Self::OpenAiChat),"openai-responses"=>Some(Self::OpenAiResponses),"antigravity"=>Some(Self::Antigravity),_=>None}}
}

pub fn translate_request(source:&str,model:&str,payload:Bytes,stream:bool,context:&RequestContext,model_info:Option<&ModelInfo>)->Result<TranslatedRequest,ExecutionError>{
    let pair=Pair::from_format(source,ANTIGRAVITY).ok_or_else(||gemini::error(format!("unsupported Antigravity source format: {source}")))?;
    let converted=if pair==Pair::Antigravity{let input:Value=serde_json::from_slice(&payload).map_err(|e|gemini::error(e.to_string()))?;let mut request=input.get("request").filter(|v|v.is_object()).cloned().unwrap_or(input);normalize_request(&mut request);request}else{let translated=gemini::translate_request(source,model,payload,stream,context,model_info)?;let mut request:Value=serde_json::from_slice(&translated.body).map_err(|e|gemini::error(e.to_string()))?;normalize_request(&mut request);request};
    let mut envelope=json!({"project":"","request":converted,"model":model});
    if stream{envelope["request"]["stream"]=json!(true);}
    let body=serde_json::to_vec(&envelope).map(Bytes::from).map_err(|e|gemini::error(e.to_string()))?;
    Ok(TranslatedRequest{body,configuration_updates_changed:false})
}

fn normalize_request(request:&mut Value){
    request.as_object_mut().map(|object|object.remove("model"));
    if request.get("system_instruction").is_some(){if request.get("systemInstruction").is_none(){request["systemInstruction"]=request["system_instruction"].clone();}request.as_object_mut().map(|object|object.remove("system_instruction"));}
    if let Some(instruction)=request.get_mut("systemInstruction"){if instruction.is_object(){instruction["role"]=json!("user");let mut texts=Vec::new();for part in instruction["parts"].as_array().into_iter().flatten(){if let Some(s)=part["text"].as_str().filter(|s|!s.is_empty()){texts.push(s.to_owned());}}if !texts.is_empty(){instruction["parts"]=json!([{"text":texts.join("\n\n")}]);}}}
    if let Some(contents)=request.get_mut("contents").and_then(Value::as_array_mut){let mut prev="";for content in contents{let parts=content["parts"].as_array().cloned().unwrap_or_default();let has_response=parts.iter().any(|part|part.get("functionResponse").is_some()||part.get("function_response").is_some());if !matches!(content["role"].as_str(),Some("user"|"model")){content["role"]=json!(if has_response||prev!="user"{"user"}else{"model"});}prev=content["role"].as_str().unwrap_or_default();for part in content["parts"].as_array_mut().into_iter().flatten(){for(from,to)in[("function_call","functionCall"),("function_response","functionResponse"),("inline_data","inlineData"),("file_data","fileData"),("thought_signature","thoughtSignature")]{if let Some(v)=part.as_object_mut().and_then(|o|o.remove(from)){part.as_object_mut().map(|o|{o.entry(to.to_owned()).or_insert(v);});}}if let Some(response)=part.get_mut("functionResponse").and_then(Value::as_object_mut){if response.get("response").is_some_and(Value::is_string){let old=response.remove("response").unwrap_or(Value::Null);response.insert("response".into(),json!({"output":old}));}}}}
    }
}

pub struct ResponseState{pub gemini:gemini::ResponseState,pub source:std::sync::Arc<str>}
impl ResponseState{pub fn new(source:&str,model:&str)->Self{Self{gemini:gemini::ResponseState::new(source,model),source:source.into()}}}

pub fn translate_response(source:&str,model:&str,original:Bytes,translated:Bytes,frame:Bytes,state:&mut ResponseState,context:&RequestContext,model_info:Option<&ModelInfo>)->Result<Vec<Bytes>,ExecutionError>{
    let data=gemini::event_data(&frame);let value:Value=serde_json::from_slice(data).map_err(|e|gemini::error(format!("invalid Antigravity event: {e}")))?;let inner=value.get("response").cloned().unwrap_or(value);if source==ANTIGRAVITY{return Ok(vec![frame]);}let bytes=Bytes::from(serde_json::to_vec(&inner).map_err(|e|gemini::error(e.to_string()))?);gemini::translate_response(source,model,original,translated,bytes,&mut state.gemini,context,model_info)
}
pub fn translate_nonstream(source:&str,model:&str,original:Bytes,translated:Bytes,raw:Bytes,context:&RequestContext,model_info:Option<&ModelInfo>)->Result<Bytes,ExecutionError>{if source==ANTIGRAVITY{return Ok(raw);}let value:Value=serde_json::from_slice(&raw).map_err(|e|gemini::error(format!("invalid Antigravity response: {e}")))?;let inner=value.get("response").cloned().unwrap_or(value);let bytes=Bytes::from(serde_json::to_vec(&inner).map_err(|e|gemini::error(e.to_string()))?);gemini::translate_nonstream(source,model,original,translated,bytes,context,model_info)}
pub fn translate_count(_source:&str,_count:i64,raw:Bytes)->Bytes{raw}
use crate::translate::gemini;
