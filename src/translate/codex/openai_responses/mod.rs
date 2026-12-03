use serde_json::{Value,json};
use super::util::*;
pub fn request(source:&Value)->Value{
 let mut out=source.clone();
 if let Some(input)=out.get("input").and_then(Value::as_str){out["input"]=json!([message("user",vec![text("user",input)])]);}
 out["stream"]=json!(true);out["store"]=json!(false);
 if out.get("parallel_tool_calls")!=Some(&Value::Bool(false)){out["parallel_tool_calls"]=json!(true)}
 let mut include=vec![json!("reasoning.encrypted_content")];for allowed in ["web_search_call.action.sources","web_search_call.results","output.encrypted_content"]{if arr(field(source,"include")).iter().any(|v|s(v)==allowed){include.push(json!(allowed))}}out["include"]=Value::Array(include);
 if out.get("max_output_tokens").is_none_or(Value::is_null){for name in ["max_completion_tokens","max_tokens"]{if let Some(v)=out.get(name).filter(|v|v.is_number()).cloned(){out["max_output_tokens"]=v;break}}}
 if out.get("service_tier").is_some(){if let Some(t)=tier(field(&out,"service_tier")){out["service_tier"]=json!(t)}else{out.as_object_mut().unwrap().remove("service_tier");}}
 for name in ["max_completion_tokens","max_tokens","temperature","top_p","truncation","prompt_cache_options","prompt_cache_retention","context_management","user"]{out.as_object_mut().unwrap().remove(name);}
 if let Some(items)=out.get_mut("input").and_then(Value::as_array_mut){for item in items{if let Some(map)=item.as_object_mut(){map.remove("prompt_cache_breakpoint");for name in ["content","output"]{if let Some(parts)=map.get_mut(name).and_then(Value::as_array_mut){for part in parts{if let Some(map)=part.as_object_mut(){map.remove("prompt_cache_breakpoint");}}}}if s(field(item,"role"))=="system"{item["role"]=json!("developer")}if s(field(item,"type"))=="function_call"&&item.get("arguments").and_then(Value::as_str).is_some_and(|v|v.trim().is_empty()){item["arguments"]=json!("{}");}}}
 for path in ["/tools","/tool_choice/tools"]{if let Some(tools)=out.pointer_mut(path).and_then(Value::as_array_mut){for tool in tools{builtin(tool)}}}if let Some(choice)=out.get_mut("tool_choice"){builtin(choice)}
 out
}
fn builtin(tool:&mut Value){if matches!(s(field(tool,"type")),"web_search_preview"|"web_search_preview_2025_03_11"){tool["type"]=json!("web_search")}}
