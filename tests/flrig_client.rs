//! What FlrigClient sends to FLRig, and how it takes each kind of answer.

use sdrplayctl::flrig::FlrigClient;
use std::sync::mpsc::{Receiver, channel};

struct SentRequest {
    content_type: Option<String>,
    body: String,
}

/// Answers every request with the same status and body, and passes on what it
/// was sent.
fn start_server(status: u16, body: String) -> (FlrigClient, Receiver<SentRequest>) {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind fake FLRig");
    let addr = server.server_addr().to_ip().expect("fake FLRig IP address");
    let (sent_tx, sent_rx) = channel();
    std::thread::spawn(move || {
        for mut request in server.incoming_requests() {
            let mut sent = SentRequest {
                content_type: request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Content-Type"))
                    .map(|header| header.value.to_string()),
                body: String::new(),
            };
            request
                .as_reader()
                .read_to_string(&mut sent.body)
                .expect("read request");
            let _ = sent_tx.send(sent);
            let header: tiny_http::Header = "Content-Type: text/xml".parse().unwrap();
            let response = tiny_http::Response::from_string(body.clone())
                .with_status_code(status)
                .with_header(header);
            let _ = request.respond(response);
        }
    });
    (
        FlrigClient::new(&addr.ip().to_string(), addr.port()).expect("valid address"),
        sent_rx,
    )
}

/// `value` is what goes inside the response's <value> element.
fn response(value: &str) -> String {
    format!(
        "<?xml version=\"1.0\"?><methodResponse><params><param><value>{value}</value></param></params></methodResponse>"
    )
}

fn client_answering(value: &str) -> FlrigClient {
    start_server(200, response(value)).0
}

#[tokio::test]
async fn frequency_is_read_from_a_string_and_truncated_to_whole_hz() {
    for (value, hz) in [
        ("<string>14070000</string>", 14_070_000),
        ("<string>14070000.9</string>", 14_070_000),
        ("<string>0</string>", 0),
        ("14070000", 14_070_000), // XML-RPC: no type means string
    ] {
        let client = client_answering(value);
        assert_eq!(client.get_vfo().await.expect(value), hz, "{value}");
    }
}

#[tokio::test]
async fn frequency_that_is_not_a_number_in_a_string_is_an_error() {
    for value in [
        "<string></string>",
        "<string>none</string>",
        "<double>14070000</double>",
        "<i4>14070000</i4>",
    ] {
        let client = client_answering(value);
        assert!(client.get_vfo().await.is_err(), "{value}");
    }
}

#[tokio::test]
async fn names_are_returned_as_sent_and_may_be_empty() {
    for (value, name) in [
        ("<string>USB-D</string>", "USB-D"),
        ("<string>A&amp;B</string>", "A&B"),
        ("<string></string>", ""),
        ("", ""),
    ] {
        let client = client_answering(value);
        assert_eq!(client.get_mode().await.expect(value), name, "{value}");
        assert_eq!(client.get_xcvr().await.expect(value), name, "{value}");
    }
}

#[tokio::test]
async fn set_vfo_sends_a_double_and_accepts_any_type_of_answer() {
    for value in [
        "",
        "<string></string>",
        "<double>14250000</double>",
        "<i4>1</i4>",
    ] {
        let (client, sent) = start_server(200, response(value));
        client.set_vfo(14_250_000).await.expect(value);

        let request = sent.recv().unwrap();
        let content_type = request.content_type.expect("a Content-Type");
        assert!(content_type.starts_with("text/xml"), "{content_type}");
        assert!(
            request
                .body
                .contains("<methodName>rig.set_vfo</methodName>"),
            "{}",
            request.body
        );
        let argument = request
            .body
            .split_once("<double>")
            .and_then(|(_, rest)| rest.split_once("</double>"))
            .map(|(number, _)| number.parse::<f64>().unwrap());
        assert_eq!(argument, Some(14_250_000.0), "{}", request.body);
    }
}

#[tokio::test]
async fn fault_is_an_error() {
    let fault = "<?xml version=\"1.0\"?><methodResponse><fault><value><struct>\
        <member><name>faultCode</name><value><i4>-1</i4></value></member>\
        <member><name>faultString</name><value><string>no such method</string></value></member>\
        </struct></value></fault></methodResponse>";
    let (client, _sent) = start_server(200, fault.to_string());
    let error = client.set_vfo(14_250_000).await.expect_err("a fault");
    assert!(format!("{error:#}").contains("no such method"), "{error:#}");
}

// The status itself is not looked at: XML-RPC reports its errors as faults.
#[tokio::test]
async fn http_error_without_an_xml_rpc_answer_is_an_error() {
    for body in ["", "Internal Server Error"] {
        let (client, _sent) = start_server(500, body.to_string());
        assert!(client.get_vfo().await.is_err(), "{body:?}");
    }
}

#[test]
fn host_that_cannot_be_in_a_url_is_refused() {
    for host in ["", "my rig"] {
        assert!(FlrigClient::new(host, 12345).is_err(), "{host:?}");
    }
}

#[tokio::test]
async fn malformed_answer_is_an_error() {
    let (client, _sent) = start_server(200, "not XML".to_string());
    assert!(client.get_vfo().await.is_err());
}
