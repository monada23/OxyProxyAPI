// Gemini wire-format translation, ported from the pinned CLIProxyAPI translator registrations.
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::{TranslatedRequest, common::signature::{self, BlockKind}},
};

pub const GEMINI: &str = "gemini";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    Claude,
    Codex,
    Gemini,
    Interactions,
    OpenAiChat,
    OpenAiResponses,
    Antigravity,
}

impl Pair {
    pub fn from_format(source: &str, target: &str) -> Option<Self> {
        if target != GEMINI { return None; }
        match source {
            "claude" => Some(Self::Claude),
            "codex" | "openai-response" => Some(Self::Codex),
            "gemini" => Some(Self::Gemini),
            "interactions" => Some(Self::Interactions),
            "openai" => Some(Self::OpenAiChat),
            "openai-responses" => Some(Self::OpenAiResponses),
            "antigravity" => Some(Self::Antigravity),
            _ => None,
        }
    }
}

pub fn translate_request(source: &str, model: &str, payload: Bytes, _stream: bool, _context: &RequestContext, _model_info: Option<&ModelInfo>) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(source, GEMINI).ok_or_else(|| error(format!("unsupported Gemini source format: {source}")))?;
    let input: Value = serde_json::from_slice(&payload).map_err(|e| error(format!("invalid request JSON: {e}")))?;
    if !input.is_object() { return Err(error("request must be a JSON object")); }
    let mut output = match pair {
        Pair::Gemini => input.clone(),
        Pair::Antigravity => input.get("request").filter(|v| v.is_object()).cloned().unwrap_or_else(|| input.clone()),
        Pair::Claude => claude_request(&input, model)?,
        Pair::Codex | Pair::OpenAiResponses => responses_request(&input, model)?,
        Pair::OpenAiChat => chat_request(&input, model)?,
        Pair::Interactions => interactions_request(&input, model)?,
    };
    if output.get("model").is_none() { output["model"] = json!(model); }
    if pair == Pair::Gemini { normalize_request(&mut output); }
    let body = serde_json::to_vec(&output).map(Bytes::from).map_err(|e| error(e.to_string()))?;
    Ok(TranslatedRequest { body, configuration_updates_changed: false })
}

fn claude_request(input: &Value, model: &str) -> Result<Value, ExecutionError> {
    let mut output = retain_unknown(input, &["model", "system", "messages", "tools", "tool_choice", "max_tokens", "temperature", "top_p", "stop_sequences", "metadata", "stream", "thinking"]);
    output["model"] = json!(model);
    if let Some(system) = input.get("system") {
        let parts = if let Some(text) = system.as_str() { vec![json!({"text": text})] }
            else { values(system).iter().filter(|part| part["type"] == "text").filter_map(|part| part.get("text").cloned()).map(|text| json!({"text":text})).collect() };
        if !parts.is_empty() { output["systemInstruction"] = json!({"parts":parts}); }
    }
    let messages = values(&input["messages"]);
    let mut contents = Vec::with_capacity(messages.len());
    let mut tool_names = BTreeMap::<String, String>::new();
    for message in messages {
        let role = match text(&message["role"]) { "assistant" => "model", "user" | "system" | "developer" => "user", _ => continue };
        let content = message.get("content").cloned().unwrap_or(Value::Null);
        let blocks = if content.is_array() { values(&content).to_vec() } else if content.is_string() { vec![json!({"type":"text","text":content})] } else { Vec::new() };
        let mut parts = Vec::new();
        for block in blocks {
            match text(&block["type"]) {
                "text" => if let Some(value) = block.get("text") { parts.push(json!({"text":value})); },
                "thinking" => if let Some(value) = block.get("thinking") { let signature = block["signature"].as_str().filter(|s| signature::normalize_gemini(s, false, BlockKind::Thinking).is_some()).unwrap_or(""); let mut part=json!({"text":value,"thought":true}); if !signature.is_empty(){part["thoughtSignature"]=json!(signature);} parts.push(part); },
                "tool_use" => {
                    let name = text(&block["name"]); let id = text(&block["id"]);
                    if !id.is_empty() && !name.is_empty() { tool_names.insert(id.to_owned(), name.to_owned()); }
                    let mut call=json!({"name":sanitize_name(name),"args":block.get("input").filter(|v|v.is_object()).cloned().unwrap_or_else(||json!({}))});
                    if !id.is_empty(){call["id"]=json!(id);}
                    call["thoughtSignature"]=json!(signature::GEMINI_BYPASS);
                    parts.push(json!({"functionCall":call,"thoughtSignature":signature::GEMINI_BYPASS}));
                }
                "tool_result" => {
                    let id=text(&block["tool_use_id"]); if id.is_empty(){continue;}
                    let name=tool_names.get(id).map(String::as_str).unwrap_or(id);
                    let result=block.get("content").cloned().unwrap_or(Value::Null);
                    let result=if block["is_error"]==true {json!({"error":result})} else {json!({"result":result})};
                    parts.push(json!({"functionResponse":{"id":id,"name":sanitize_name(name),"response":result}}));
                }
                "image" => {
                    let source=&block["source"];
                    if text(&source["type"])=="base64" && !text(&source["data"]).is_empty() { parts.push(json!({"inlineData":{"mimeType":text(&source["media_type"]),"data":text(&source["data"])}})); }
                    else if !text(&source["url"]).is_empty() { parts.push(json!({"fileData":{"fileUri":text(&source["url"]),"mimeType":text(&source["media_type"])}})); }
                }
                "document" => {
                    if let Some(source)=block.get("source") { if !text(&source["data"]).is_empty() { parts.push(json!({"inlineData":{"mimeType":text(&source["media_type"]),"data":text(&source["data"])}})); } }
                }
                _ => {}
            }
        }
        if !parts.is_empty() { contents.push(json!({"role":role,"parts":parts})); }
    }
    output["contents"] = json!(contents);
    copy_generation(input, &mut output, &[ ("max_tokens", "maxOutputTokens"), ("temperature", "temperature"), ("top_p", "topP"), ("stop_sequences", "stopSequences") ]);
    if input.get("tools").is_some() { output["tools"] = json!(claude_tools(&input["tools"])); }
    if let Some(choice)=input.get("tool_choice") { output["toolConfig"]=json!({"functionCallingConfig":{"mode":match text(&choice["type"]){"any"|"tool"=>"ANY","none"=>"NONE",_=>"AUTO"}}}); }
    if output.get("generationConfig").is_some_and(Value::is_object) && output["generationConfig"].as_object().is_some_and(Map::is_empty) { output.as_object_mut().unwrap().remove("generationConfig"); }
    Ok(output)
}

fn chat_request(input: &Value, model: &str) -> Result<Value, ExecutionError> {
    let mut output=retain_unknown(input,&["model","messages","tools","tool_choice","max_tokens","max_completion_tokens","temperature","top_p","stop","stream","response_format","user","n","parallel_tool_calls"]);
    output["model"]=json!(model);
    let mut contents=Vec::new(); let mut system=Vec::new();
    for message in values(&input["messages"]) {
        let role=text(&message["role"]);
        if matches!(role,"system"|"developer") { let content=message_content(&message["content"]); if !content.is_empty(){system.push(json!({"text":content}));} continue; }
        if role=="tool" { let id=text(&message["tool_call_id"]); contents.push(json!({"role":"user","parts":[{"functionResponse":{"id":id,"name":id,"response":{"result":message_content(&message["content"])}}}]})); continue; }
        let target_role=if role=="assistant" {"model"} else {"user"}; let mut parts=Vec::new();
        if let Some(calls)=message.get("tool_calls").and_then(Value::as_array){for call in calls{let function=&call["function"];let args=parse_json_or_string(text(&function["arguments"]));parts.push(json!({"functionCall":{"id":text(&call["id"]),"name":sanitize_name(text(&function["name"])),"args":args},"thoughtSignature":signature::GEMINI_BYPASS}));}}
        let content=&message["content"];
        if let Some(s)=content.as_str(){if !s.is_empty(){parts.push(json!({"text":s}));}}
        else {for piece in values(content){match text(&piece["type"]){"text"|"input_text"=>if piece["text"].is_string(){parts.push(json!({"text":piece["text"]}));},"image_url"|"input_image"=>{let url=if piece["image_url"].is_string(){text(&piece["image_url"])}else{text(&piece["image_url"]["url"])}; if let Some((mime,data))=data_url(url){parts.push(json!({"inlineData":{"mimeType":mime,"data":data}}));}else if !url.is_empty(){parts.push(json!({"fileData":{"fileUri":url}}));}},_=>{}}}}
        if !parts.is_empty(){contents.push(json!({"role":target_role,"parts":parts}));}
    }
    if !system.is_empty(){output["systemInstruction"]=json!({"parts":system});}
    output["contents"]=json!(contents);
    copy_generation(input,&mut output,&[("max_tokens","maxOutputTokens"),("max_completion_tokens","maxOutputTokens"),("temperature","temperature"),("top_p","topP"),("stop","stopSequences")]);
    if let Some(tools)=input.get("tools"){output["tools"]=json!(chat_tools(tools));}
    if let Some(choice)=input.get("tool_choice"){output["toolConfig"]=json!({"functionCallingConfig":{"mode":if choice=="none"{"NONE"}else if choice=="required"{"ANY"}else{"AUTO"}}});}
    Ok(output)
}

fn responses_request(input:&Value, model:&str)->Result<Value,ExecutionError>{
    let mut output=retain_unknown(input,&["model","input","instructions","tools","tool_choice","max_output_tokens","temperature","top_p","stream","metadata","text","reasoning","service_tier"]);
    output["model"]=json!(model);
    let instructions=input.get("instructions").and_then(Value::as_str).unwrap_or_default(); if !instructions.is_empty(){output["systemInstruction"]=json!({"parts":[{"text":instructions}]});}
    let mut contents=Vec::new(); let mut user_parts=Vec::new(); let mut assistant_parts=Vec::new();
    let entries=match &input["input"]{Value::String(s)=>vec![json!({"type":"message","role":"user","content":s})],Value::Array(a)=>a.clone(),_=>Vec::new()};
    for entry in entries { match text(&entry["type"]) {
        "message"=>{let role=text(&entry["role"]);let target=if role=="assistant"{"model"}else{"user"};let mut parts=Vec::new();let c=&entry["content"];if let Some(s)=c.as_str(){if !s.is_empty(){parts.push(json!({"text":s}));}}else{for item in values(c){match text(&item["type"]){"input_text"|"output_text"|"text"=>parts.push(json!({"text":item["text"]})),"input_image"=>{let url=text(&item["image_url"]);if let Some((mime,data))=data_url(url){parts.push(json!({"inlineData":{"mimeType":mime,"data":data}}));}else if !url.is_empty(){parts.push(json!({"fileData":{"fileUri":url}}));}},_=>{}}}}if !parts.is_empty(){contents.push(json!({"role":target,"parts":parts}));}},
        "function_call"=>{let args=parse_json_or_string(text(&entry["arguments"]));assistant_parts.push(json!({"functionCall":{"id":text(&entry["call_id"]),"name":sanitize_name(text(&entry["name"])),"args":args},"thoughtSignature":signature::GEMINI_BYPASS}));},
        "function_call_output"=>user_parts.push(json!({"functionResponse":{"id":text(&entry["call_id"]),"name":text(&entry["call_id"]),"response":{"result":entry.get("output").cloned().unwrap_or(Value::Null)}}})),
        _=>{}
    }}
    if !assistant_parts.is_empty(){contents.push(json!({"role":"model","parts":assistant_parts}));} if !user_parts.is_empty(){contents.push(json!({"role":"user","parts":user_parts}));}
    output["contents"]=json!(contents);
    copy_generation(input,&mut output,&[("max_output_tokens","maxOutputTokens"),("temperature","temperature"),("top_p","topP")]);
    if let Some(tools)=input.get("tools"){output["tools"]=json!(chat_tools(tools));}
    Ok(output)
}

fn interactions_request(input:&Value, model:&str)->Result<Value,ExecutionError>{
    let mut output=retain_unknown(input,&["model","input","system_instruction","generation_config","tools","tool_choice","stream"]);
    output["model"]=json!(model);
    if let Some(system)=input.get("system_instruction"){output["systemInstruction"]=json!({"parts":[{"text":system}]});}
    let mut contents=Vec::new();let mut parts=Vec::new();let value=&input["input"];
    if let Some(s)=value.as_str(){parts.push(json!({"text":s}));} else {for step in values(value){match text(&step["type"]){"message"=>{let role=if text(&step["role"])=="assistant"{"model"}else{"user"};let content=step.get("content").cloned().unwrap_or(Value::Null);let parts=if content.is_string(){vec![json!({"text":content})]}else{values(&content).iter().filter_map(|p|p.get("text").map(|t|json!({"text":t}))).collect()};if !parts.is_empty(){contents.push(json!({"role":role,"parts":parts}));}},"function_call"=>parts.push(json!({"functionCall":{"id":text(&step["id"]),"name":sanitize_name(text(&step["name"])),"args":step.get("arguments").cloned().unwrap_or_else(||json!({}))},"thoughtSignature":signature::GEMINI_BYPASS})),"function_result"=>parts.push(json!({"functionResponse":{"id":text(&step["call_id"]),"name":text(&step["call_id"]),"response":{"result":step.get("result").cloned().unwrap_or(Value::Null)}}})),_=>{}}}}
    if !parts.is_empty(){contents.push(json!({"role":"user","parts":parts}));} output["contents"]=json!(contents);
    if let Some(config)=input.get("generation_config"){let mut gen=config.clone();rename(&mut gen,"max_output_tokens","maxOutputTokens");rename(&mut gen,"top_p","topP");rename(&mut gen,"top_k","topK");output["generationConfig"]=gen;}
    if let Some(tools)=input.get("tools"){output["tools"]=json!(chat_tools(tools));}
    Ok(output)
}

fn normalize_request(body:&mut Value){
    if let Some(contents)=body.get_mut("contents").and_then(Value::as_array_mut){let mut previous="";for content in contents{let response=values(&content["parts"]).iter().any(|part|part.get("functionResponse").is_some()||part.get("function_response").is_some());let role=text(&content["role"]);if role!="user"&&role!="model"{content["role"]=json!(if response{"user"}else if previous=="user"{"model"}else{"user"});}previous=text(&content["role"]);}}
    if let Some(tools)=body.get_mut("tools").and_then(Value::as_array_mut){for tool in tools{rename(tool,"functionDeclarations","function_declarations");if let Some(declarations)=tool.get_mut("function_declarations").and_then(Value::as_array_mut){for declaration in declarations{if declaration.get("parameters").is_some(){rename(declaration,"parameters","parametersJsonSchema");}}}}}
    for key in ["generationConfig","generation_config"]{if let Some(config)=body.get_mut(key){for (from,to) in [("max_output_tokens","maxOutputTokens"),("top_p","topP"),("top_k","topK"),("stop_sequences","stopSequences"),("response_mime_type","responseMimeType"),("response_json_schema","responseJsonSchema")]{rename(config,from,to);}}}
    if let Some(contents)=body.get_mut("contents").and_then(Value::as_array_mut){for content in contents{if let Some(parts)=content.get_mut("parts").and_then(Value::as_array_mut){for part in parts{for (from,to) in [("function_call","functionCall"),("function_response","functionResponse"),("inline_data","inlineData"),("file_data","fileData"),("thought_signature","thoughtSignature")]{rename(part,from,to);}if let Some(raw)=part.get("thoughtSignature").and_then(Value::as_str){let block=if part.get("functionCall").is_some(){BlockKind::FunctionCall}else{BlockKind::Thinking};if let Some(valid)=signature::normalize_gemini(raw,false,block){part["thoughtSignature"]=json!(valid);}else{part.as_object_mut().map(|m|m.remove("thoughtSignature"));}}}}}}
}

fn retain_unknown(input:&Value, known:&[&str])->Value{let mut result=Map::new();if let Some(object)=input.as_object(){for(k,v)in object{if !known.contains(&k.as_str()){result.insert(k.clone(),v.clone());}}}Value::Object(result)}
fn values(value:&Value)->&[Value]{value.as_array().map_or(&[],Vec::as_slice)}
fn text(value:&Value)->&str{value.as_str().unwrap_or_default()}
fn message_content(value:&Value)->String{if let Some(s)=value.as_str(){return s.to_owned();}values(value).iter().filter_map(|p|p.get("text").and_then(Value::as_str)).collect::<Vec<_>>().join("")}
fn sanitize_name(name:&str)->String{name.chars().map(|c|if c.is_ascii_alphanumeric()||c=='_'||c=='-' {c}else{'_'}).take(64).collect()}
fn parse_json_or_string(raw:&str)->Value{serde_json::from_str(raw).unwrap_or_else(|_|json!({}))}
fn rename(value:&mut Value,from:&str,to:&str){if let Some(object)=value.as_object_mut(){if let Some(v)=object.remove(from){object.entry(to.to_owned()).or_insert(v);}}}
fn copy_generation(input:&Value,output:&mut Value,fields:&[(&str,&str)]){let mut generation=output.get("generationConfig").and_then(Value::as_object).cloned().unwrap_or_default();for(from,to)in fields{if let Some(value)=input.get(*from){generation.insert((*to).to_owned(),value.clone());}}if !generation.is_empty(){output["generationConfig"]=Value::Object(generation);}}
fn chat_tools(tools:&Value)->Vec<Value>{values(tools).iter().filter_map(|tool|{let function=tool.get("function").unwrap_or(tool);let name=function.get("name")?;let mut declaration=json!({"name":sanitize_name(text(name))});for key in ["description","parameters"]{if let Some(v)=function.get(key){let target=if key=="parameters"{"parametersJsonSchema"}else{key};declaration[target]=v.clone();}}Some(json!({"functionDeclarations":[declaration]}))}).collect()}
fn claude_tools(tools:&Value)->Vec<Value>{values(tools).iter().filter_map(|tool|{let mut declaration=Map::new();for key in ["name","description","input_schema"]{if let Some(v)=tool.get(key){let target=if key=="input_schema"{"parametersJsonSchema"}else{key};declaration.insert(target.to_owned(),v.clone());}}(!declaration.is_empty()).then_some(json!({"functionDeclarations":[Value::Object(declaration)]}))}).collect()}
fn data_url(url:&str)->Option<(&str,&str)>{let rest=url.strip_prefix("data:")?;let(mime,data)=rest.split_once(",")?;Some((mime.strip_suffix(";base64")?,data))}

#[derive(Default)]
pub struct ResponseState{pub source:Arc<str>,pub model:Arc<str>,pub accumulated:Value,pub terminal:bool,pub usage:Value}
impl ResponseState{pub fn new(source:&str,model:&str)->Self{Self{source:Arc::from(source),model:Arc::from(model),accumulated:json!({"parts":[]}),terminal:false,usage:Value::Null}}}

pub fn translate_response(source:&str,model:&str,_original:Bytes,_translated:Bytes,frame:Bytes,state:&mut ResponseState,_context:&RequestContext,_model_info:Option<&ModelInfo>)->Result<Vec<Bytes>,ExecutionError>{
    let payload=sse_data(&frame);if payload==b"[DONE]"{state.terminal=true;return Ok(Vec::new());}
    let value:Value=serde_json::from_slice(payload).map_err(|e|error(format!("invalid Gemini stream event: {e}")))?;
    if let Some(usage)=value.get("usageMetadata"){state.usage=usage.clone();}
    let response=translate_response_value(source,model,&value,false)?;
    if source==GEMINI||source=="antigravity"{return Ok(vec![encode(&response)]);}
    if source=="openai"{let choices=values(&response["choices"]);let choice=choices.first().cloned().unwrap_or_default();return Ok(vec![encode(&json!({"id":response["id"],"object":"chat.completion.chunk","created":0,"model":response["model"],"choices":[{"index":0,"delta":choice["message"],"finish_reason":choice["finish_reason"]}]}))]);}
    if source=="claude"{let content=values(&response["content"]);let mut outputs=Vec::new();for (i,block) in content.iter().enumerate(){if block.get("text").is_some(){outputs.push(encode(&json!({"type":"content_block_delta","index":i,"delta":{"type":"text_delta","text":block["text"]}})));}}if !outputs.is_empty(){return Ok(outputs);}return Ok(vec![encode(&response)]);}
    Ok(vec![encode(&response)])
}

pub fn translate_nonstream(source:&str,model:&str,_original:Bytes,_translated:Bytes,raw:Bytes,_context:&RequestContext,_model_info:Option<&ModelInfo>)->Result<Bytes,ExecutionError>{let payload=sse_data(&raw);let value:Value=serde_json::from_slice(payload).map_err(|e|error(format!("invalid Gemini response: {e}")))?;Ok(encode(&translate_response_value(source,model,&value,true)?))}

fn translate_response_value(source:&str,model:&str,value:&Value,_complete:bool)->Result<Value,ExecutionError>{
    let response=value.get("response").filter(|v|v.is_object()).unwrap_or(value);
    if source==GEMINI {return Ok(response.clone());}
    let candidate=values(&response["candidates"]).first().cloned().unwrap_or_default();let parts=values(&candidate["content"]["parts"]);let mut text_out=String::new();let mut calls=Vec::new();let mut claude_content=Vec::new();let mut interactions_output=Vec::new();
    for part in parts {if let Some(text)=part.get("text").and_then(Value::as_str){text_out.push_str(text);claude_content.push(json!({"type":"text","text":text}));interactions_output.push(json!({"type":"text","text":text}));} if let Some(call)=part.get("functionCall"){let id=call.get("id").and_then(Value::as_str).unwrap_or("call_gemini");let name=text(&call["name"]);let args=call.get("args").cloned().unwrap_or_else(||json!({}));calls.push(json!({"id":id,"type":"function","function":{"name":name,"arguments":args.to_string()}}));claude_content.push(json!({"type":"tool_use","id":id,"name":name,"input":args}));interactions_output.push(json!({"type":"function_call","id":id,"name":name,"arguments":args}));}}
    let usage=&response["usageMetadata"];let prompt=usage["promptTokenCount"].as_i64().unwrap_or(0);let output=usage["candidatesTokenCount"].as_i64().unwrap_or(0);let total=usage["totalTokenCount"].as_i64().unwrap_or(prompt+output);let reason=text(&candidate["finishReason"]);let finish=if !calls.is_empty(){"tool_calls"}else if reason=="MAX_TOKENS"{"length"}else{"stop"};
    match source {
        "antigravity"=>Ok(json!({"response":response})),
        "openai"=>Ok(json!({"id":response.get("responseId").cloned().unwrap_or(json!("chatcmpl-gemini")),"object":"chat.completion","created":0,"model":response.get("modelVersion").and_then(Value::as_str).unwrap_or(model),"choices":[{"index":0,"message":{"role":"assistant","content":if text_out.is_empty(){Value::Null}else{json!(text_out)},"tool_calls":calls},"finish_reason":finish}],"usage":{"prompt_tokens":prompt,"completion_tokens":output,"total_tokens":total}})),
        "openai-response"|"openai-responses"|"codex"=>{let mut output_items=Vec::new();if !text_out.is_empty(){output_items.push(json!({"type":"message","id":"msg_gemini","role":"assistant","status":"completed","content":[{"type":"output_text","text":text_out,"annotations":[]}]}));}for call in calls{output_items.push(json!({"type":"function_call","id":call["id"],"call_id":call["id"],"name":call["function"]["name"],"arguments":call["function"]["arguments"]}));}Ok(json!({"id":response.get("responseId").cloned().unwrap_or(json!("resp_gemini")),"object":"response","status":"completed","model":model,"output":output_items,"usage":{"input_tokens":prompt,"output_tokens":output,"total_tokens":total,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":0}}}))},
        "claude"=>{let stop_reason=if !calls.is_empty(){"tool_use"}else if reason=="MAX_TOKENS"{"max_tokens"}else{"end_turn"};Ok(json!({"id":response.get("responseId").cloned().unwrap_or(json!("msg_gemini")),"type":"message","role":"assistant","model":model,"content":claude_content,"stop_reason":stop_reason,"stop_sequence":Value::Null,"usage":{"input_tokens":prompt,"output_tokens":output}}))},
        "interactions"=>Ok(json!({"id":response.get("responseId").cloned().unwrap_or(json!("interaction_gemini")),"object":"interaction","status":"completed","model":model,"output":interactions_output,"usage":{"input_tokens":prompt,"output_tokens":output,"total_tokens":total}})),
        _=>Err(error(format!("unsupported Gemini response format: {source}"))),
    }
}

pub fn translate_count(source:&str,count:i64,raw:Bytes)->Bytes{match source{"gemini"|"antigravity"=>raw,"openai"=>encode(&json!({"prompt_tokens":count,"total_tokens":count,"completion_tokens":0})),"claude"=>encode(&json!({"input_tokens":count})),"interactions"=>encode(&json!({"input_tokens":count})),_=>encode(&json!({"input_tokens":count,"output_tokens":0,"total_tokens":count,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":0}}))}}
pub fn event_data(frame:&[u8])->&[u8]{for line in frame.split(|b|*b==b'\n'){let line=line.strip_suffix(b"\r").unwrap_or(line);if let Some(data)=line.strip_prefix(b"data:"){return data.strip_prefix(b" ").unwrap_or(data);}}frame}
fn encode(value:&Value)->Bytes{Bytes::from(serde_json::to_vec(value).expect("JSON value serialization"))}
pub(crate) fn error(message:impl Into<String>)->ExecutionError{let message=message.into();ExecutionError{status:http::StatusCode::BAD_REQUEST,body:Bytes::from(message.clone()),message,headers:http::HeaderMap::new(),retry_after:None,request_scoped:true,stream_truncated:false,transient_rate_limit:false,accepted:false}}
