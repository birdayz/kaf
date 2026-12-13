use super::*;

// Both lookups need Price to compare its short Avro name. Only the winner
// has seen Currency when the client retires that version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_recoveries_share_the_first_pinned_import_graph() {
    let orders = Subject::new("orders");
    let (schema, _) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    for withdraw in [false, true] {
        let (_, found) = order_replies(&avro_order("Price", "price").1);
        let (price, currency) = avro_imports();
        let (gate, hold) = response_gate();
        let mock = serve_with(move |method, path, _, _| match (method, path) {
            ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
            ("POST", LOOKUP) => (200, found.to_string(), vec![]),
            ("GET", PRICE) => {
                hold();
                (200, price.to_string(), vec![])
            }
            ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
            ("DELETE", CURRENCY) => (200, "1".into(), vec![]),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&mock.url);
        let receipt = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!((receipt.id, receipt.version), (7, None));
        let copy = receipt.clone();
        let mut calls = vec![
            ("POST", REGISTER),
            ("POST", LOOKUP),
            ("GET", PRICE),
            ("POST", LOOKUP),
            ("GET", PRICE),
            ("GET", CURRENCY),
        ];
        let slow = reg.registration_version(&orders, &schema, false, &receipt);
        let (result, ()) = tokio::join!(slow, async {
            gate.started().await;
            let winner = reg
                .registration_version(&orders, &schema, false, &copy)
                .await
                .unwrap();
            assert_eq!(winner, Some(3));
            if withdraw {
                let child = Subject::new("currency");
                let pin = Version::Number(1);
                reg.delete_version(&child, pin, false).await.unwrap();
                // Simulate a stale GET after DELETE. Identical bytes under a
                // fresh pin let the slow walk succeed on its own evidence.
                assert_eq!(reg.version(&child, pin, false).await.unwrap().id, 4);
                calls.extend([("DELETE", CURRENCY), ("GET", CURRENCY)]);
            }
            assert_requests(&mock, &calls, &body);
            gate.release();
        });
        if withdraw {
            assert_stale(result.unwrap_err(), CURRENCY);
        } else {
            assert_eq!(result.unwrap(), Some(3));
        }
        assert_requests(&mock, &calls, &body);
    }
}
