use hyperstor_client::{Client, ClientError};
use hyperstor_map::{ClusterMap, replicated_pool};
use hyperstor_proto::{Msg, VERSION, encode_frame};
use hyperstor_reactor::net::{TcpListener, TcpStream};
use hyperstor_reactor::{block_on, spawn};
use hyperstor_rpc::read_frame;
use std::rc::Rc;

async fn request(s: &TcpStream, have_epoch: u64) -> u64 {
    let (h, msg, _) = read_frame(s).await.unwrap();
    assert_eq!(msg, Msg::GetMap { have_epoch });
    h.req
}

fn map(epoch: u64) -> ClusterMap {
    let mut m = ClusterMap::new(1);
    m.epoch = epoch;
    m
}

async fn reply(s: &TcpStream, req: u64, m: ClusterMap) {
    let msg = Msg::Map {
        epoch: m.epoch,
        map: m.encode(),
    };
    s.write_all(encode_frame(req, &msg, &[])).await.0.unwrap();
}

async fn connect() -> (Rc<Client>, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let connecting = spawn(Client::connect(addr, 1));
    let (s, _) = listener.accept().await.unwrap();
    let (h, msg, _) = read_frame(&s).await.unwrap();
    assert!(matches!(msg, Msg::Hello { .. }));
    let hello = Msg::HelloOk {
        version: VERSION,
        node: 1,
        map_epoch: 1,
    };
    let frame = encode_frame(h.req, &hello, &[]);
    s.write_all(frame).await.0.unwrap();
    reply(&s, request(&s, 0).await, map(1)).await;
    (connecting.await.unwrap(), s)
}

#[test]
fn a_late_reply_cannot_roll_the_map_back() {
    block_on(async {
        let (client, s) = connect().await;
        // Both replies are newer than the map the requests named.
        let refresh = || {
            let c = client.clone();
            spawn(async move { c.refresh_map().await.unwrap() })
        };
        let first = refresh();
        let a = request(&s, 1).await;
        let second = refresh();
        let b = request(&s, 1).await;
        reply(&s, b, map(3)).await;
        second.await;
        assert_eq!(client.map().epoch, 3);
        reply(&s, a, map(2)).await;
        first.await;
        assert_eq!(client.map().epoch, 3);
    });
}

#[test]
fn a_later_read_can_find_a_pool_once_the_member_catches_up() {
    block_on(async {
        let (client, s) = connect().await;
        let member = spawn(async move {
            // The member has applied a newer map, but not the pool creation yet.
            reply(&s, request(&s, 1).await, map(2)).await;
            let mut latest = map(3);
            latest.add_pool(replicated_pool(1, "vol", 1, 1));
            reply(&s, request(&s, 2).await, latest).await;
        });

        // A zero-length read resolves the pool without contacting a storage node.
        let first = client.read(1, 1, 0, 0).await;
        assert!(matches!(first, Err(ClientError::NoPool(1))));
        assert_eq!(client.map().epoch, 2);
        assert!(client.read(1, 1, 0, 0).await.unwrap().is_empty());
        member.await;
        assert!(client.map().pools.contains_key(&1));
    });
}
