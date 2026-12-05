package config

import (
 "encoding/json"
 "os"
 "reflect"
 "strings"
 "testing"
 "time"
)

// Export the pinned Go decoder's actual field graph, including embedded SDK fields.
func TestOxyConfigSchemaExport(t *testing.T) {
 var schema func(reflect.Type) any
 schema = func(typ reflect.Type) any {
  pointer:=typ.Kind()==reflect.Pointer
  for typ.Kind()==reflect.Pointer {typ=typ.Elem()}
  if typ == reflect.TypeOf(time.Duration(0)) { return map[string]any{"kind":"duration", "pointer":pointer} }
  out:=map[string]any{"kind":typ.Kind().String(),"pointer":pointer}
  if typ.Name()!="" {out["name"]=typ.Name()}
  switch typ.Kind() {
  case reflect.Struct:
   fields:=map[string]any{}
   for i:=0;i<typ.NumField();i++ { f:=typ.Field(i); tag:=strings.Split(f.Tag.Get("yaml"),",")[0]; if f.PkgPath!="" || tag=="-" {continue}; if f.Anonymous {sub:=schema(f.Type).(map[string]any)["fields"].(map[string]any); for k,v:=range sub {fields[k]=v};continue}; if tag=="" {tag=strings.ToLower(f.Name)}; fields[tag]=schema(f.Type) }
   out["fields"]=fields
  case reflect.Slice,reflect.Array,reflect.Map: out["element"]=schema(typ.Elem())
  case reflect.Int,reflect.Int8,reflect.Int16,reflect.Int32,reflect.Int64,reflect.Uint,reflect.Uint8,reflect.Uint16,reflect.Uint32,reflect.Uint64: out["bits"]=typ.Bits()
  }
  return out
 }
 out:=map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","schema":schema(reflect.TypeOf(Config{}))}
 paths:=[][2]string{};for _,p:=range v8Paths {paths=append(paths,[2]string{p.old,p.current})};out["paths"]=paths
 aliases:=[][2]string{};for _,p:=range v8Aliases {aliases=append(aliases,[2]string{p.old,p.current})};out["aliases"]=aliases
 shared:=[][2]string{};for _,p:=range v8SharedStructPaths {shared=append(shared,[2]string{p.old,p.current})};out["shared"]=shared
 data,err:=json.MarshalIndent(out,"","  ");if err!=nil {t.Fatal(err)};if err=os.WriteFile(os.Getenv("OXY_CONFIG_SCHEMA_OUT"),data,0600);err!=nil {t.Fatal(err)}
}
