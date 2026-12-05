// Standalone Go 1.26.10 TLS interoperability oracle. Never used by the product.
package main

import (
 "bufio"
 "io"
 "encoding/binary"
 "crypto/ecdsa"
 "crypto/elliptic"
 "crypto/rand"
 "crypto/tls"
 "crypto/x509"
 "crypto/x509/pkix"
 "encoding/json"
 "fmt"
 "math/big"
 "net"
 "os"
 "strconv"
 "time"
)

func must(err error) { if err != nil { panic(err) } }
func main() {
 group, err := strconv.ParseUint(os.Args[1], 0, 16); must(err)
 count, err := strconv.Atoi(os.Args[2]); must(err)
 key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader); must(err)
 template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName:"localhost"}, DNSNames:[]string{"localhost"}, NotBefore:time.Now().Add(-time.Hour), NotAfter:time.Now().Add(time.Hour), KeyUsage:x509.KeyUsageDigitalSignature, ExtKeyUsage:[]x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid:true}
 der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key); must(err)
 config := &tls.Config{Certificates:[]tls.Certificate{{Certificate:[][]byte{der},PrivateKey:key}},MinVersion:tls.VersionTLS13,MaxVersion:tls.VersionTLS13,CurvePreferences:[]tls.CurveID{tls.CurveID(group)}}
 if len(os.Args)>3 && os.Args[3]=="h2" { config.NextProtos=[]string{"h2"} }
 listener, err := net.Listen("tcp", "127.0.0.1:0"); must(err); defer listener.Close()
 encoder := json.NewEncoder(os.Stdout)
 must(encoder.Encode(map[string]any{"address":listener.Addr().String(),"certificate":der}))
 states := make([]map[string]any,0,count)
 for range count {
  raw, err := listener.Accept(); must(err)
  conn := tls.Server(raw, config)
  must(conn.SetDeadline(time.Now().Add(5*time.Second)))
  must(conn.Handshake())
  if len(os.Args)>3 && os.Args[3]=="h2" {
   preface:=make([]byte,24); _,err=io.ReadFull(conn,preface);must(err)
   _,err=conn.Write([]byte{0,0,0,4,0,0,0,0,0});must(err)
   var settings,block []byte
   var streamID uint32
   for { header:=make([]byte,9);_,err=io.ReadFull(conn,header);must(err); length:=int(header[0])<<16|int(header[1])<<8|int(header[2]);body:=make([]byte,length);_,err=io.ReadFull(conn,body);must(err)
    if header[3]==4 && header[4]&1==0 { settings=append(header,body...) }
    if header[3]==1 {streamID=binary.BigEndian.Uint32(header[5:]);if header[4]&8!=0 {pad:=int(body[0]);body=body[1:len(body)-pad]};if header[4]&32!=0 {body=body[5:]};block=append(block,body...)}
    if header[3]==9 {block=append(block,body...)}
    if (header[3]==1 || header[3]==9) && header[4]&4!=0 {break}
   }
   must(encoder.Encode(map[string]any{"preface":preface,"settings":settings,"block":block}))
   response:=[]byte{0,0,1,1,5,0,0,0,0,0x88};binary.BigEndian.PutUint32(response[5:9],streamID);_,err=conn.Write(response);must(err);must(conn.Close());return
  }
  reader := bufio.NewReader(conn)
  for { line, err := reader.ReadString('\n'); must(err); if line == "\r\n" { break } }
  _, err = fmt.Fprint(conn,"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"); must(err)
  state:=conn.ConnectionState()
  exporter, err:=state.ExportKeyingMaterial("oxyproxy-test",nil,32); must(err)
  states=append(states,map[string]any{"group":uint16(state.CurveID),"resumed":state.DidResume,"finished":state.HandshakeComplete,"exporter":exporter})
  must(conn.Close())
 }
 must(encoder.Encode(states))
}
