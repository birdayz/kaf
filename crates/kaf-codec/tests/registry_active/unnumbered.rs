//! An ID-only registration cannot refresh an older writer's evidence just
//! because the registry assigned both writers to the same subject.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_empty_list_retires_only_the_earlier_id_only_writer() {
    const INT: &str = r#""int""#;
    const LONG: &str = r#""long""#;
    for snapshot in [&[][..], &[1][..]] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, body| {
            let reply = match (method, path) {
                ("POST", REGISTER) => match serde_json::from_str::<Value>(body) {
                    Ok(v) if v == json!({"schema":INT}) => json!({"id":7}),
                    Ok(v) if v == json!({"schema":LONG}) => json!({"id":8}),
                    _ => return (422, "{}".into(), vec![]),
                },
                ("GET", "/schemas/ids/7") => json!({"schema":INT}),
                ("GET", "/schemas/ids/8") => json!({"schema":LONG}),
                ("GET", REGISTER) => {
                    hold();
                    json!(snapshot)
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let orders = Subject::new("orders");
        let register = async |text: &str| {
            let file = NewSchema::new(SchemaType::Avro, text);
            enc.from_file("t", &file, Some(orders.clone()), true, false, None)
                .await
                .unwrap()
        };
        let check = |writer: &kaf_codec::EncodeSchema, id: u8| {
            assert_eq!(writer.info.version, None);
            let encoded = enc.encode(writer, &json!(42)).unwrap();
            assert_eq!(encoded.bytes, [0, 0, 0, 0, id, 84]);
            assert_eq!(encoded.header, None);
        };
        let first = register(INT).await;
        let numeric = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        let (active, second) = tokio::join!(reg.versions(&orders, false), async {
            gate.started().await;
            let second = register(LONG).await;
            // Publication by itself is not evidence that the first writer is gone.
            check(&first, 7);
            check(&second, 8);
            gate.release();
            second
        });
        assert_eq!(active.unwrap(), snapshot);
        if snapshot.is_empty() {
            let err = enc.encode(&first, &json!(42)).unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { url, .. })
                if url.ends_with(REGISTER)),
                "{err}"
            );
        } else {
            check(&first, 7);
        }
        check(&second, 8);
        check(&numeric, 7);
        let calls = server.recorded.requests.lock().unwrap();
        let targets: Vec<_> = calls
            .iter()
            .map(|r| r.split_once(" HTTP/").unwrap().0)
            .collect();
        assert_eq!(
            targets,
            [
                "POST /subjects/orders/versions",
                "GET /schemas/ids/7",
                "GET /subjects/orders/versions",
                "POST /subjects/orders/versions",
                "GET /schemas/ids/8"
            ]
        );
    }
}
