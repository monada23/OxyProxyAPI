use base64::Engine;
use btls::{
    asn1::Asn1Time,
    bn::BigNum,
    hash::MessageDigest,
    pkey::{PKey, Private},
    rsa::Rsa,
    ssl::{Ssl, SslAcceptor, SslMethod, SslVerifyMode},
    x509::{
        X509, X509Name, X509NameRef, X509Req,
        extension::{BasicConstraints, SubjectAlternativeName},
    },
};
use bytes::Bytes;
use oxyproxy_api::{
    home::{
        HomeClient,
        certificate::config_from_jwt,
        resp::{Connection, Frame},
    },
    runtime::{cli::CliOptions, modes::CommandMode},
    transport::{Transport, TransportConfig},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{pin::Pin, sync::Arc, time::Duration};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

fn key() -> PKey<Private> {
    PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap()
}
fn name(common: &str) -> X509Name {
    let mut name = X509Name::builder().unwrap();
    name.append_entry_by_text("CN", common).unwrap();
    name.build()
}
fn certificate(
    subject: &X509NameRef,
    public: &btls::pkey::PKeyRef<btls::pkey::Public>,
    signer: &PKey<Private>,
    issuer: Option<&X509>,
    ca: bool,
) -> X509 {
    let mut cert = X509::builder().unwrap();
    cert.set_version(2).unwrap();
    cert.set_serial_number(
        &BigNum::from_u32(if ca { 1 } else { 2 })
            .unwrap()
            .to_asn1_integer()
            .unwrap(),
    )
    .unwrap();
    cert.set_subject_name(subject).unwrap();
    cert.set_issuer_name(issuer.map(|cert| cert.subject_name()).unwrap_or(subject))
        .unwrap();
    cert.set_pubkey(public).unwrap();
    cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    let constraints = if ca {
        BasicConstraints::new().critical().ca().build().unwrap()
    } else {
        BasicConstraints::new().critical().build().unwrap()
    };
    cert.append_extension(&constraints).unwrap();
    if !ca {
        let san = SubjectAlternativeName::new()
            .ip("127.0.0.1")
            .build(&cert.x509v3_context(issuer.map(|cert| cert.as_ref()), None))
            .unwrap();
        cert.append_extension(&san).unwrap();
    }
    cert.sign(signer, MessageDigest::sha256()).unwrap();
    cert.build()
}
fn public(key: &PKey<Private>) -> PKey<btls::pkey::Public> {
    PKey::public_key_from_pem(&key.public_key_to_pem().unwrap()).unwrap()
}
fn enrollment_jwt(port: u16, fingerprint: &str) -> String {
    let payload = json!({"certificate_id":"fixture-node","cluster_id":"fixture-cluster","ca_fingerprint":fingerprint,"enrollment_secret":"fixture-enrollment","ip":"127.0.0.1","port":port});
    format!(
        "e30.{}.signature",
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&payload).unwrap())
    )
}

#[tokio::test]
async fn home_enrolls_real_csr_then_requires_mutual_tls_and_reuses_files() {
    tokio::time::timeout(Duration::from_secs(10),async{
        let ca_key=key();let ca=certificate(&name("Fixture CA"),&public(&ca_key),&ca_key,None,true);let fingerprint=format!("{:x}",Sha256::digest(ca.to_der().unwrap()));let server_key=key();let server_cert=certificate(&name("127.0.0.1"),&public(&server_key),&ca_key,Some(&ca),false);
        let mut acceptor=SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();acceptor.set_certificate(&server_cert).unwrap();acceptor.set_private_key(&server_key).unwrap();acceptor.cert_store_mut().add_cert(ca.clone()).unwrap();acceptor.set_verify(SslVerifyMode::PEER|SslVerifyMode::FAIL_IF_NO_PEER_CERT);let acceptor=acceptor.build();
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let port=listener.local_addr().unwrap().port();let jwt=enrollment_jwt(port,&fingerprint);
        let peer=tokio::spawn(async move{
            let(stream,_)=listener.accept().await.unwrap();let mut connection=Connection::new(stream);let Frame::Array(Some(arguments))=connection.receive().await.unwrap()else{panic!("not RESP command")};let arguments=arguments.into_iter().map(|arg|arg.bytes().unwrap().unwrap()).collect::<Vec<_>>();assert_eq!(arguments.len(),5);assert_eq!(arguments[0],"CERTIFICATE");assert_eq!(arguments[1],"REQUEST");assert_eq!(arguments[2],"fixture-node");assert_eq!(arguments[3],"fixture-enrollment");let csr=X509Req::from_pem(&arguments[4]).unwrap();let public=csr.public_key().unwrap();assert!(csr.verify(&public).unwrap());assert_eq!(csr.subject_name().entries().next().unwrap().data().as_utf8().unwrap().to_string(),"fixture-node");let client_cert=certificate(csr.subject_name(),&public,&ca_key,Some(&ca),false);
            let body=serde_json::to_vec(&json!({"ok":true,"certificate":String::from_utf8(client_cert.to_pem().unwrap()).unwrap(),"ca":String::from_utf8(ca.to_pem().unwrap()).unwrap()})).unwrap();let mut response=format!("${}\r\n",body.len()).into_bytes();response.extend_from_slice(&body);response.extend_from_slice(b"\r\n");connection.stream.write_all(&response).await.unwrap();drop(connection);
            let(stream,_)=listener.accept().await.unwrap();let mut stream=tokio_btls::SslStream::new(Ssl::new(acceptor.context()).unwrap(),stream).unwrap();Pin::new(&mut stream).accept().await.unwrap();assert!(stream.ssl().peer_certificate().is_some());let mut connection=Connection::new(stream);assert_eq!(connection.receive().await.unwrap(),Frame::Array(Some(vec![Frame::Bulk(Some(Bytes::from_static(b"PING")))])));connection.stream.write_all(b"+PONG\r\n").await.unwrap();
        });
        let root=tempfile::tempdir().unwrap();let transport=Arc::new(Transport::new(TransportConfig::default()).unwrap());let config=config_from_jwt(&jwt,root.path(),transport.clone(),&CancellationToken::new()).await.unwrap();let client=HomeClient::new(config,transport.clone());client.ping(&CancellationToken::new()).await.unwrap();peer.await.unwrap();client.close();
        let original=std::fs::read(root.path().join("client-key.pem")).unwrap();config_from_jwt(&jwt,root.path(),transport.clone(),&CancellationToken::new()).await.unwrap();assert_eq!(std::fs::read(root.path().join("client-key.pem")).unwrap(),original);assert!(config_from_jwt(&enrollment_jwt(port,&"0".repeat(64)),root.path(),transport,&CancellationToken::new()).await.is_err());
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;for name in["client-crt.pem","client-key.pem","home-ca-crt.pem"]{assert_eq!(std::fs::metadata(root.path().join(name)).unwrap().permissions().mode()&0o777,0o600);}}
    }).await.unwrap();
}

#[tokio::test]
async fn certificate_resp_limits_reject_oversize_before_reading_payload() {
    for bytes in [
        b"$1048577\r\n".to_vec(),
        [vec![b'+'], vec![b'x'; 65537]].concat(),
    ] {
        let (mut writer, reader) = tokio::io::duplex(bytes.len() + 1);
        writer.write_all(&bytes).await.unwrap();
        let mut connection = Connection::new(reader);
        let error = connection
            .receive_limited(1 << 20, 64 << 10)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("limit"));
    }
}
#[test]
fn legacy_discover_json_enters_discovery_without_server() {
    let options =
        CliOptions::parse(["-discover-json"].map(str::to_owned), &Default::default()).unwrap();
    assert_eq!(options.mode(), CommandMode::Discover);
}
