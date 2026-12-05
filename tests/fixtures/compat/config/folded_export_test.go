package config

import (
 "encoding/json"
 "os"
 "testing"
 "unicode/utf16"
)

func TestOxyConfigFoldedExport(t *testing.T) {
 type row struct {Name string `json:"name"`; Input []byte `json:"input"`; ParseOK bool `json:"parse_ok"`; PrepareOK bool `json:"prepare_ok"`; Prepared []byte `json:"prepared,omitempty"`}
 cases:=[]struct{name,raw string}{
  {"ascii folded","value: >+ # content\n  one\n  two\n\n"},
  {"NEL folded","value: >+ # content\n  one\u0085  two\u0085\n"},
  {"LS folded","value: >+ # content\n  one\u2028  two\u2028\n"},
  {"PS folded","value: >+ # content\n  one\u2029  two\u2029\n"},
  {"nested indentation","outer:\n    value: >2+ # content\n        one\n      two\n\n"},
  {"explicit indentation","value: >4+ # content\n      one\n    two\n\n"},
  {"blank leading","value: >+ # content\n\n      one\n      two\n\n"},
  {"empty folded","value: >- # content\n"},
  {"single break","value: >+ # content\n\n"},
  {"trailing space","value: >- # content\n  one \n"},
  {"space before break","value: >+ # content\n  one \n\n  two\n"},
  {"leading tab","value: >2- # content\n  \tone\n"},
  {"tag and anchor","value: !!str &v >+ # content\n  one\n  two\n\ncopy: *v\n"},
  {"suffix folded","value: >+ # content\n  one\u0085  two\u0085\n--- # retained\nsecond: >+\n  untouched\n\n"},
 }
 rows:=[]row{}
 for _,tc:=range cases {for _,encoding:=range []string{"utf8","bom","utf16le","utf16be"} {
  raw:=[]byte(tc.raw);switch encoding {case "bom":raw=append([]byte{0xef,0xbb,0xbf},raw...);case "utf16le","utf16be":raw=[]byte{0xff,0xfe};if encoding=="utf16be"{raw=[]byte{0xfe,0xff}};for _,u:=range utf16.Encode([]rune(tc.raw)){if encoding=="utf16le"{raw=append(raw,byte(u),byte(u>>8))}else{raw=append(raw,byte(u>>8),byte(u))}}}
  _,parseErr:=DecodeFirstConfigDocument(raw);prepared,err:=PrepareConfigBytesForUploadWithOptional(raw,false);rows=append(rows,row{tc.name+"/"+encoding,raw,parseErr==nil,err==nil,prepared})
 }}
 data,err:=json.MarshalIndent(map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":rows},"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(os.Getenv("OXY_FOLDED_FIXTURE_OUT"),data,0600);err!=nil{t.Fatal(err)}
}
