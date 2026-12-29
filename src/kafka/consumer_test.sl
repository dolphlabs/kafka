import "strings";
import "time";

// A consumer whose broker is never dialled.
fn offline_consumer() -> Consumer {
    let cl = Client { cfg: config(["127.0.0.1:1"]), crc: crc_tables(), clock: new_clock(), lock: make_mutex(), seeds: [],
                      brokers: {}, conns: {}, topics: {}, interest: {}, cluster_id: "", controller: -1, meta_ns: 0,
                      meta_lock: make_mutex(), meta_stale: false, coords: {}, uids: 0, closed: false };
    let cr = new_consumer(cl, consumer_options("g"));
    guard let c = cr else let e = err_of(cr) { panic(e); }
    return c;
}

fn fail_fetches(c: Consumer, node: int, n: int, done: chan[int]) {
    let plan = FetchPlan { node: node, parts: [], seqs: [], offsets: [] };
    let res = FetchResp { throttle_ms: 0, error_code: 29, session_id: 0, parts: [], frame: b"" };
    for _ in 0..n {
        handle_fetch(c, plan, res);
    }
    chan_send(done, 0);
}

fn rejoin_often(c: Consumer, n: int, done: chan[int]) {
    for i in 0..n {
        set_member_id(c, "member-" + to_str(i % 10));
    }
    chan_send(done, 0);
}

fn poll_errors(c: Consumer, n: int, done: chan[int]) {
    let odd = 0;
    for _ in 0..n {
        let r = poll(c, until_of(time.mono()));
        if let ms = r {
            if len(ms) != 0 { odd += 1; }
        } else let e = err_of(r) {
            if !strings.contains(e, "fetch from broker ") { odd += 1; }
        }
        if len(member_id(c)) != 8 { odd += 1; }
    }
    chan_send(done, odd);
}

// Each broker's fetch runs in a task of its own, and the group in another:
// the error the next poll reports and the member id are strings they
// replace while poll and the caller read them.
fn test_errors_and_member_id_are_read_whole() {
    let c = offline_consumer();
    set_member_id(c, "member-0");
    let done: chan[int] = make_chan(8);
    for node in 0..4 { spawn fail_fetches(c, node, 20000, done); }
    spawn rejoin_often(c, 20000, done);
    for _ in 0..2 { spawn poll_errors(c, 5000, done); }
    let odd = 0;
    for _ in 0..7 { odd += chan_recv(done) ?? 1; }
    assert(odd == 0);
    stop_clock(c.cl.clock);
}
