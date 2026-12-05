package config

import (
 "encoding/json"
 "os"
 "reflect"
 "strings"
 "testing"
 "gopkg.in/yaml.v3"
)

func TestOxyConfigTypedExport(t *testing.T) {
 type row struct { Name string `json:"name"`; Input []byte `json:"input"`; Required string `json:"required"`; Optional string `json:"optional"` }
 type probe struct {path string; value any}
 var walk func(reflect.Type,string) []probe
 walk=func(typ reflect.Type,path string) []probe {
  for typ.Kind()==reflect.Pointer {typ=typ.Elem()}
  out:=[]probe{}
  if path!="" && typ.Kind()!=reflect.Interface {var bad any=[]any{};if typ.Kind()==reflect.Slice {bad=map[string]any{}};out=append(out,probe{path,bad})}
  switch typ.Kind() {
  case reflect.Struct:
   for i:=0;i<typ.NumField();i++ {f:=typ.Field(i);tag:=strings.Split(f.Tag.Get("yaml"),",")[0];if f.PkgPath!=""||tag=="-"{continue};if f.Anonymous {out=append(out,walk(f.Type,path)...);continue};if tag==""{tag=strings.ToLower(f.Name)};for _,p:=range walk(f.Type,path+"."+tag){out=append(out,probe{p.path,map[string]any{tag:p.value}})}}
  case reflect.Map:
   for _,p:=range walk(typ.Elem(),path+".probe") {out=append(out,probe{p.path,map[string]any{"probe":p.value}})}
  case reflect.Slice:
   for _,p:=range walk(typ.Elem(),path+".0") {out=append(out,probe{p.path,[]any{p.value}})}
  }
  return out
 }
 classify:=func(raw []byte, optional bool) string {out,err:=PrepareConfigBytesForUploadWithOptional(raw,optional);if err!=nil{return "error"};if out==nil{return "standby"};return "prepared"}
 rows:=[]row{}
 for _,p:=range walk(reflect.TypeOf(Config{}),"") {raw,err:=yaml.Marshal(p.value);if err!=nil{t.Fatal(err)};rows=append(rows,row{p.path,raw,classify(raw,false),classify(raw,true)})}
 data,err:=json.MarshalIndent(map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":rows},"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(os.Getenv("OXY_TYPED_FIXTURE_OUT"),data,0600);err!=nil{t.Fatal(err)}
}
