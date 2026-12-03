package responses_test

import (
 "context"
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "time"
 "regexp"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/claude"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/gemini"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/interactions"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/openai/chat-completions"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/openai/responses"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOxyProxyFixtureExport(t *testing.T) {
 time.Local=time.UTC
 normalize:=func(b []byte)string{return regexp.MustCompile(`"updated":"[^"]*"`).ReplaceAllString(string(b),`"updated":"<clock>"`)}
 dir:=os.Getenv("OXY_FIXTURE_OUT"); if dir=="" {t.Fatal("OXY_FIXTURE_OUT required")}
 input,err:=os.ReadFile(filepath.Join(dir,"inputs.json"));if err!=nil{t.Fatal(err)}
 var cases []struct{Name string `json:"name"`; Format string `json:"format"`; Model string `json:"model"`; Stream bool `json:"stream"`; Request json.RawMessage `json:"request"`; Events []json.RawMessage `json:"events"`; Response json.RawMessage `json:"response"`};if err=json.Unmarshal(input,&cases);err!=nil{t.Fatal(err)}
 results:=make([]map[string]any,0,len(cases))
 for _,c:=range cases {
  from:=tr.Format(c.Format);to:=tr.FormatCodex
  env:=tr.TranslateRequestEnvelope(context.Background(),from,to,tr.RequestEnvelope{Format:from,Model:c.Model,Stream:c.Stream,Body:c.Request})
  r:=map[string]any{"name":c.Name,"request":json.RawMessage(env.Body),"configuration_updates_changed":env.ConfigurationUpdatesChanged}
  if env.Err!=nil {r["error"]=env.Err.Error()}
  var state any
  chunks:=make([][]string,0,len(c.Events))
  for _,event:=range c.Events {out:=tr.TranslateStream(context.Background(),to,from,c.Model,c.Request,env.Body,append([]byte("data: "),event...),&state);s:=make([]string,0,len(out));for _,b:=range out{s=append(s,normalize(b))};chunks=append(chunks,s)}
  r["chunks"]=chunks
  if len(c.Response)>0 {var p any;r["response"]=string(tr.TranslateNonStream(context.Background(),to,from,c.Model,c.Request,env.Body,c.Response,&p))}
  r["count"]=string(tr.TranslateTokenCount(context.Background(),to,from,17,[]byte(`{"response":{"usage":{"input_tokens":17,"output_tokens":0,"total_tokens":17}}}`)))
  results=append(results,r)
 }
 data,err:=json.MarshalIndent(map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":results,"normalizations":[]string{"interaction.updated wall-clock timestamp"}},"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(dir,"oracle.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
