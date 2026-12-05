package responses

import (
 "context"
 "encoding/json"
 "fmt"
 "os"
 "path/filepath"
 "strings"
 "testing"
)

// Run using a Go overlay into the pinned translator package; no production Go files change.
func TestOxyResponsesToolReverseExport(t *testing.T) {
 out := os.Getenv("OXY_FIXTURE_OUT")
 if out == "" { t.Fatal("OXY_FIXTURE_OUT required") }
 type call struct { name, args, id string; choice, index int }
 type scenario struct { name, request, finish string; calls []call; frames []string }
 shell := `{"tools":[{"type":"shell","environment":{"type":"local"}}],"tool_choice":{"type":"shell"}}`
 search := `{"tools":[{"type":"tool_search","execution":"client"}],"tool_choice":{"type":"tool_search"}}`
 ns := `{"input":[{"type":"additional_tools","tools":[{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"exec"},{"type":"function","name":"wait"}]}]}],"tool_choice":{"type":"future_choice","unknown":{"preserve":true}}}`
 longName := strings.Repeat("prefix_", 11)+"exec"
 longNs := `{"tools":[{"type":"namespace","name":"long_namespace","tools":[{"type":"custom","name":"`+longName+`"}]}]}`
 tail := strings.Repeat("a",60)+"exec"
 alias1 := capResponsesChatToolName(tail+"_1")
 alias2 := capResponsesChatToolName(tail+"_2")
 aliasRequest := `{"tools":[{"type":"namespace","name":"left","tools":[{"type":"custom","name":"`+tail+`"}]},{"type":"namespace","name":"right","tools":[{"type":"function","name":"`+tail+`"}]},{"type":"function","name":"`+tail+`"}],"tool_choice":{"type":"function","name":"`+tail+`","namespace":"right"}}`
 scenarios := []scenario{
  {"shell",shell,"tool_calls",[]call{{"__cpa_local_shell",`{"commands":["pwd","echo 测试"],"timeout_ms":1000,"max_output_length":null}`,"shell",0,0}},nil},
  {"shell_collision",`{"tools":[{"type":"shell","environment":{"type":"local"}},{"type":"function","name":"__cpa_local_shell"},{"type":"custom","name":"__cpa_local_shell_1"}],"tool_choice":{"type":"shell"}}`,"tool_calls",[]call{{"__cpa_local_shell_2",`{"commands":["pwd"]}`,"shell",0,0},{"__cpa_local_shell",`{"ordinary":true}`,"plain",0,1}},nil},
  {"search",search,"tool_calls",[]call{{"tool_search",` {"query":"edit","limit":8} `,"search",0,0}},nil},
  {"search_collision",`{"tools":[{"type":"tool_search","execution":"client"},{"type":"function","name":"tool_search"},{"type":"namespace","name":"ns","tools":[{"type":"custom","name":"tool_search_1"}]}]}`,"tool_calls",[]call{{"tool_search_2",`{"query":"edit"}`,"search",0,0},{"tool_search",`{}`,"plain",0,1}},nil},
  {"search_discovered",`{"tools":[{"type":"tool_search","execution":"client"}],"input":[{"type":"tool_search_output","execution":"client","call_id":"previous","tools":[{"type":"namespace","name":"editor","tools":[{"type":"custom","name":"edit"}]}]}]}`,"tool_calls",[]call{{"edit",`{"input":"text(\"测试\\n\");"}`,"edit",0,0}},nil},
  {"namespace_local",ns,"tool_calls",[]call{{"exec",`{"input":"text(\"测试\\n\");"}`,"exec",0,0},{"wait",`{"ms":1}`,"wait",0,1},{"unknown",`{}`,"unknown",0,2}},nil},
  {"namespace_qualified",ns,"tool_calls",[]call{{"functions__exec",`{"input": {"code":1}}`,"exec",0,0}},nil},
  {"namespace_flat_wins",`{"tools":[{"type":"function","name":"editor__edit"},{"type":"namespace","name":"editor","tools":[{"type":"custom","name":"edit"}]}]}`,"tool_calls",[]call{{"editor__edit",`{"input":"not custom"}`,"flat",0,0}},nil},
  {"namespace_ambiguous",`{"tools":[{"type":"namespace","name":"first","tools":[{"type":"custom","name":"exec"}]},{"type":"namespace","name":"second","tools":[{"type":"custom","name":"exec"}]}]}`,"tool_calls",[]call{{"exec",`{"input":"ambiguous"}`,"ambiguous",0,0},{"first__exec",`{"input":"first"}`,"first",0,1}},nil},
  {"namespace_alias",longNs,"tool_calls",[]call{{"long_namespace__"+longName,`{"input":"raw"}`,"raw",0,0},{longName,`{"input":"local"}`,"local",0,1},{strings.Repeat("prefix_",8)+"exec",`{"input":"unknown"}`,"unknown",0,2}},nil},
  {"namespace_alias_collisions",aliasRequest,"tool_calls",[]call{{alias1,`{"input":"left"}`,"left",0,0},{alias2,`{"x":1}`,"right",0,1},{"unknownprefix__"+tail,`{"x":2}`,"unknown",0,2}},nil},
  {"namespace_qualification",`{"tools":[{"type":"namespace","name":"mcp__server__","tools":[{"type":"custom","name":"edit"}]},{"type":"namespace","name":"other","tools":[{"type":"function","name":"mcp__fully_qualified"},{"type":"function","name":"other__already"}]}]}`,"tool_calls",[]call{{"mcp__server__edit",`{"input":"edit"}`,"edit",0,0},{"mcp__fully_qualified",`{}`,"mcp",0,1},{"other__already",`{}`,"already",0,2}},nil},
  {"custom_raw_input",`{"tools":[{"type":"custom","name":"exec"}]}`,"tool_calls",[]call{{"exec",`{"input": { "code" : [1, 2] }}`,"raw",0,0}},nil},
  {"unknown_identity",`{"tools":[{"type":"function","name":"f"}],"tool_choice":{"type":"unknown","name":"future","extra":true}}`,"tool_calls",[]call{{"future",`{"x":1}`,"",3,7}},nil},
  {"single_custom_no_name",`{"tools":[{"type":"namespace","name":"ns","tools":[{"type":"custom","name":"exec"}]}]}`,"tool_calls",[]call{{"",`{"input":"nameless"}`,"",0,0}},nil},
  {"multi_choice",search,"tool_calls",[]call{{"tool_search",`{"query":"second"}`,"second",2,5},{"unknown",`{"x":1}`,"first",0,5}},nil},
  {"empty_function",`{"tools":[{"type":"function","name":"f"}]}`,"tool_calls",[]call{{"f","","",0,0}},nil},
  {"empty_search",search,"tool_calls",[]call{{"tool_search","","",0,0}},nil},
  {"search_array",search,"tool_calls",[]call{{"tool_search",`[]`,"search",0,0}},nil},
  {"search_partial",search,"length",[]call{{"tool_search",`{"query":`,"search",0,0}},nil},
  {"search_hosted_unmapped",`{"tools":[{"type":"tool_search","execution":"server"}]}`,"tool_calls",[]call{{"tool_search",`{"query":"hosted"}`,"hosted",0,0}},nil},
 }
 for i, args := range []string{`{}`,`{"commands":[]}`,`{"commands":[""]}`,`{"commands":[1]}`,`{"commands":["pwd"],"extra":true}`,`{"commands":["pwd"],"timeout_ms":0}`,`{"commands":["pwd"],"max_output_length":1.5}`,`{"commands":["pwd"],"timeout_ms":"2"}`,`{"commands":["pwd"]`} {
  scenarios=append(scenarios,scenario{fmt.Sprintf("invalid_shell_%d",i),shell,"tool_calls",[]call{{"__cpa_local_shell",args,"bad",0,0}},nil})
 }
 chunk := func(choices []any) string { b,_:=json.Marshal(map[string]any{"id":"resp_fixture","object":"chat.completion.chunk","created":1,"model":"m","choices":choices}); return "data: "+string(b) }
 tc := func(index int, id,name,args string) any { return map[string]any{"index":index,"id":id,"type":"function","function":map[string]any{"name":name,"arguments":args}} }
 choice := func(index int, calls []any, finish any) any {return map[string]any{"index":index,"delta":map[string]any{"tool_calls":calls},"finish_reason":finish} }
 scenarios=append(scenarios,
  scenario{"delayed_identity",shell,"",nil,[]string{chunk([]any{choice(0,[]any{tc(4,"","",`{"commands":`)},nil),choice(0,[]any{tc(1,"ordinary","f",`{}`)},nil)}),chunk([]any{choice(0,[]any{tc(4,"shell","__cpa_local_shell",`["pwd"]}`)},"tool_calls")}),"data: [DONE]"}},
  scenario{"identity_first_wins",search,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"first","tool_search",`{"query":`)},nil)}),chunk([]any{choice(0,[]any{tc(0,"second","unknown",`"x"}`)},"tool_calls")}),"data: [DONE]"}},
  scenario{"unfinished_search",search,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"search","tool_search",`{"query":`)},nil)}),"data: [DONE]"}},
  scenario{"done_valid_shell",shell,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"shell","__cpa_local_shell",`{"commands":["pwd"]}`)},nil)}),"data: [DONE]"}},
  scenario{"shell_with_text",shell,"",nil,[]string{chunk([]any{map[string]any{"index":0,"delta":map[string]any{"content":"Run it"}}}),chunk([]any{choice(0,[]any{tc(0,"shell","__cpa_local_shell",`{"commands":["pwd"]}`)},"tool_calls")}),"data: [DONE]"}},
  scenario{"fragmented_json_escape",ns,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"exec","exec",`{"input":"line\`)},nil)}),chunk([]any{choice(0,[]any{tc(0,"","",`n\u6d4b\u8bd5"}`)},"tool_calls")}),"data: [DONE]"}},
  scenario{"empty_shell",shell,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"shell","__cpa_local_shell",``)},"tool_calls")}),"data: [DONE]"}},
  scenario{"unfinished_shell",shell,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"shell","__cpa_local_shell",`{"commands":`)},nil)}),"data: [DONE]"}},
  scenario{"wrong_chunk_object",shell,"",nil,[]string{`data: {"object":"response","id":"ignored","choices":[]}`,chunk([]any{choice(0,[]any{tc(0,"shell","__cpa_local_shell",`{"commands":["pwd"]}`)},"tool_calls")}),"data: [DONE]"}},
  scenario{"terminal_repeated",search,"",nil,[]string{chunk([]any{choice(0,[]any{tc(0,"search","tool_search",`{"query":"x"}`)},"tool_calls")}),"data: [DONE]","data: [DONE]"}},

 )
 var cases []any
 for _, s := range scenarios {
  input:=[]byte(s.request)
  translated,err:=ConvertOpenAIResponsesRequestToOpenAIChatCompletions("m",input,true);if err!=nil {t.Fatal(err)}
  result:=map[string]any{"name":s.name,"input":json.RawMessage(input),"request":json.RawMessage(translated)}
  frames:=s.frames
  if s.calls!=nil {
   var choices, streamed []any
   for _, c:=range s.calls {
    choices=append(choices,map[string]any{"index":c.choice,"message":map[string]any{"role":"assistant","tool_calls":[]any{tc(c.index,c.id,c.name,c.args)}},"finish_reason":s.finish})
    // Fragment the argument bytes (including Unicode) independently of the SSE framing.
    split:=len(c.args)/2;for split>0 && split<len(c.args) && c.args[split]&0xc0==0x80 {split--}
    frames=append(frames,chunk([]any{choice(c.choice,[]any{tc(c.index,c.id,c.name,c.args[:split])},nil)}))
    streamed=append(streamed,choice(c.choice,[]any{tc(c.index,"","",c.args[split:])},nil))
   }
   frames=append(frames,chunk(streamed),chunk([]any{choice(0,nil,s.finish)}),"data: [DONE]")
   raw,_:=json.Marshal(map[string]any{"id":"resp_fixture","object":"chat.completion","created":1,"model":"m","choices":choices})
   result["response_input"]=json.RawMessage(raw)
   result["response"]=json.RawMessage(ConvertOpenAIChatCompletionsResponseToOpenAIResponsesNonStream(context.Background(),"m",input,translated,raw,nil))
  }
  var state any;var events []json.RawMessage
  for _, frame:=range frames {for _, event:=range ConvertOpenAIChatCompletionsResponseToOpenAIResponses(context.Background(),"m",input,translated,[]byte(frame),&state) {
    parts:=strings.SplitN(string(event),"\ndata: ",2);if len(parts)!=2 {t.Fatalf("invalid event %s",event)}
    events=append(events,json.RawMessage(strings.TrimSpace(parts[1])))
  }}
  result["frames"]=frames;result["events"]=events;cases=append(cases,result)
 }
 data,err:=json.MarshalIndent(map[string]any{"revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":cases},"","  ");if err!=nil {t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"response_tools.json"),data,0600);err!=nil {t.Fatal(err)}
}
