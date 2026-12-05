// Oracle: Go 1.26.10 net/http.ServeFile over a real loopback HTTP listener.
package main
import("encoding/json"; "fmt"; "io"; "net/http"; "net/http/httptest"; "os"; "path/filepath"; "strings"; "time")
func main(){
 dir,err:=os.MkdirTemp("","oxy-file-oracle"); if err!=nil{panic(err)}; defer os.RemoveAll(dir)
 stamp:=time.Date(2026,6,15,12,34,56,123456789,time.UTC)
 for _,name:=range []string{"plain.log","management.html","empty.log"}{body:="abcdef"; if name=="empty.log"{body=""}; p:=filepath.Join(dir,name); if err:=os.WriteFile(p,[]byte(body),0600);err!=nil{panic(err)};if err:=os.Chtimes(p,stamp,stamp);err!=nil{panic(err)}}
 srv:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){http.ServeFile(w,r,filepath.Join(dir,r.URL.Path))}));defer srv.Close()
 type Case struct{Name string `json:"name"`; Method string `json:"method"`; File string `json:"file"`; Headers map[string]string `json:"headers"`; Status int `json:"status"`; ResponseHeaders map[string]string `json:"response_headers"`; Body string `json:"body"`}
 var cases []Case
 add:=func(name,method,file string,h map[string]string){cases=append(cases,Case{Name:name,Method:method,File:file,Headers:h})}
 add("whole","GET","plain.log",nil);add("head","HEAD","plain.log",nil);add("html","GET","management.html",nil);add("missing","GET","missing.log",nil);add("empty","GET","empty.log",nil)
 for _,r:=range []string{"bytes=1-3","bytes=2-","bytes=-2","bytes=0-0,4-5","bytes=0-5,0-5","bytes=99-100","bytes=99-100,1-2","bytes=-0","bytes=0-999"}{add("range "+r,"GET","plain.log",map[string]string{"Range":r})}
 add("empty range","GET","empty.log",map[string]string{"Range":"bytes=0-1"});add("head multipart","HEAD","plain.log",map[string]string{"Range":"bytes=0-0,4-5"})
 add("bounded ranges","GET","plain.log",map[string]string{"Range":"bytes="+strings.Repeat("0-0,",200)+"0-0"})
 exact:=stamp.Format(http.TimeFormat);past:=stamp.Add(-time.Hour).Format(http.TimeFormat);future:=stamp.Add(time.Hour).Format(http.TimeFormat)
 for _,v:=range []string{exact,past,future,`"not-generated"`,`W/"not-generated"`}{add("if range "+v,"GET","plain.log",map[string]string{"Range":"bytes=1-3","If-Range":v})}
 for _,h:=range []map[string]string{{"If-Modified-Since":exact},{"If-Modified-Since":future},{"If-Modified-Since":past},{"If-None-Match":"*"},{"If-None-Match":`"other"`,"If-Modified-Since":future},{"If-Match":"*","If-Unmodified-Since":past},{"If-Match":`"other"`},{"If-Unmodified-Since":past},{"If-Unmodified-Since":exact},{"If-Modified-Since":stamp.Format(time.RFC850)},{"If-Modified-Since":stamp.Format(time.ANSIC)}}{add(fmt.Sprint(h),"GET","plain.log",h)}
 client:=&http.Client{Transport:&http.Transport{DisableCompression:true}}
 for i:=range cases{c:=&cases[i];req,_:=http.NewRequest(c.Method,srv.URL+"/"+c.File,nil);for k,v:=range c.Headers{req.Header.Set(k,v)};resp,err:=client.Do(req);if err!=nil{panic(err)};body,err:=io.ReadAll(resp.Body);resp.Body.Close();if err!=nil{panic(err)};c.Status=resp.StatusCode;c.ResponseHeaders=map[string]string{};for _,k:=range []string{"Content-Type","Content-Length","Content-Range","Accept-Ranges","Last-Modified","X-Content-Type-Options","Content-Encoding"}{if v:=resp.Header.Get(k);v!=""{c.ResponseHeaders[strings.ToLower(k)]=v}};if ct:=resp.Header.Get("Content-Type");strings.HasPrefix(ct,"multipart/byteranges; boundary="){boundary:=strings.TrimPrefix(ct,"multipart/byteranges; boundary=");c.ResponseHeaders["content-type"]="multipart/byteranges; boundary=BOUNDARY";body=[]byte(strings.ReplaceAll(string(body),boundary,"BOUNDARY"))};c.Body=string(body)}
 out:=map[string]any{"go_version":"go1.26.10","source":"net/http/fs.go ServeFile; CLIProxyAPI 1c0d1cd5 Gin Context.File / Context.FileAttachment","mtime_unix":stamp.Unix(),"cases":cases};enc:=json.NewEncoder(os.Stdout);enc.SetIndent("","  ");if err:=enc.Encode(out);err!=nil{panic(err)}
}
