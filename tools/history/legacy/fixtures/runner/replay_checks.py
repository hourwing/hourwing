"""Bounded Python projections of historical Rust fixture statements; no Rust binary is run."""
import ast
import re
from common import function, inorder, require

def durable(c):
    src = c.rollback() if c.variant else c.main()
    body = function(src, "write_receipt")
    ops = re.findall(r"db\.(ingest_replica|wait_durable)\(|(ReplicaReceipt \{ batch, last_lsn \})", body)
    # A fixed slow-commit schedule. A wait advances the scheduler to the LSN supplied by ingest.
    pending, durable_lsn, issued, peak = [], 0, 0, 0
    published = []
    for _ in range(4):
        for method, ret in ops:
            if method == "ingest_replica":
                issued += 1
                pending.append(issued)
                peak = max(peak,len(pending))
            elif method == "wait_durable":
                require("db.wait_durable(last_lsn).unwrap()" in body, "unknown wait argument")
                durable_lsn = pending[-1]
                pending.clear()
            elif ret:
                published.append((issued,durable_lsn))
    require(len(published)==4, "unexpected receipt shape")
    early = sum(lsn > frontier for lsn,frontier in published)
    c.metrics.update(receipts=len(published), pending_peak=peak, early_receipts=early)
    c.eq("published_before_durable",early,0)
    c.eq("peak_pending",peak,1)

def ack(c):
    src = c.rollback() if c.variant else c.main()
    worker = function(src,"worker")
    prog = function(src,"progress")
    locked = "sh.note_outcome(st.to_string(), Some(e.samples))" in worker
    if locked:
        inorder(function(src,"note_outcome"),"outcomes.lock().unwrap()", "acked_samples +=", "requests_ok +=")
        require("sh.outcomes.lock().unwrap().counts" in prog,"reader is not bound to writer lock")
    else:
        inorder(worker, "sh.acked_samples.fetch_add", "sh.ok.fetch_add")
        inorder(prog,"sh.acked_samples.load","sh.ok.load")
    # Enumerate observable prefixes; a progress read can fall between separate increments.
    samples = [5 if i % 6 == 5 else 7 for i in range(1,18)]
    total = ok = errors = 0
    snapshots = [(0,0,0)]
    for i, width in enumerate(samples):
        if i==4:
            errors += 1
            snapshots.append((total,ok,errors))
        total += width
        if not locked:
            snapshots.append((total,ok,errors))
        ok += 1
        snapshots.append((total,ok,errors))
    legal = [sum(samples[:n]) for n in range(len(samples)+1)]
    torn = sum(points != legal[count] for points,count,_ in snapshots)
    c.metrics.update(samples=total,requests_ok=ok,errors=errors,snapshots=len(snapshots),torn=torn)
    c.eq("final_counts",[total,ok,errors],[113,17,1])
    c.eq("torn_snapshots",torn,0)

def shard(c):
    body = function(c.main(),"try_claim_shard")
    if c.variant:
        body = c.edit(body,"front.fetch_max(i, Relaxed)","front.store(i, Relaxed)")
    inorder(body,"busy.compare_exchange(false, true", "cursor.load(Acquire)", "if i >= end",
            "busy.store(false, Release)","return None;", "front.", "Some(i)")
    method, = re.findall(r"front\.(fetch_max|store)\(i, Relaxed\)",body)
    histories = []
    for begin in (0,11):
        end = begin+8
        cursor, busy, front = [begin,begin+1,begin+2], [False]*3, begin
        def claim(s):
            nonlocal front
            if busy[s] or cursor[s]>=end:
                return None
            busy[s] = True
            front = max(front,cursor[s]) if method=="fetch_max" else cursor[s]
            return cursor[s]
        require(claim(0)==begin and claim(0) is None, "busy shard fixture")
        seq = [front]
        for index in (1,4,7):
            require(claim(1)==begin+index, "shard fixture claim")
            seq.append(front)
            cursor[1]+=3
            busy[1]=False
        require(claim(1) is None, "exhausted shard fixture")
        seq.append(front)
        require(claim(2)==begin+2, "late claim fixture")
        seq.append(front)
        histories.append(seq)
    c.metrics.update(ranges=2, frontiers=histories)
    c.eq("frontiers_after_late_claim",[s[-1] for s in histories],[7,18])

def preload(c):
    src = c.main()
    run = function(src, "run")
    before = "entries.first().map_or(0, |&first| ahead.touch_window(&ds.map, first))"
    if c.variant:
        run = c.edit(run,before,"0 /* first touch deferred */")
    inorder(run,"let initial_pages = if preload", "t0: Instant::now()")
    setup = run.split("let initial_pages = if preload {",1)[1].split("} else {",1)[0].strip()
    require(setup in (before,"0 /* first touch deferred */"), "unknown preload setup")
    touch = function(src,"touch_window")
    inorder(touch,".saturating_add(self.window).min(self.end)", "while self.next_page < target",
            "read_volatile(&map[self.next_page])","self.next_page += self.page_size")
    # Use the historical unit test offsets, with an explicit model page size.
    page = 4096
    offsets = [page+5,3*page+5,7*page-1]
    end = offsets[-1]+2
    def replay(enabled):
        cursor = offsets[0]//page*page
        def window(off):
            nonlocal cursor
            target = min(off+2+2*page,end)
            added = len(range(cursor,target,page))
            cursor += added*page
            return added
        initial = window(offsets[0]) if enabled and setup==before else 0
        return [initial,*(window(off) for off in offsets)],cursor//page
    counts,final = replay(True)
    c.metrics.update(model_page_bytes=page,pages_per_call=counts,first_untouched_page=final,
                     disabled_setup_pages=replay(False)[0][0])
    c.eq("preclock_and_later_page_counts",counts,[3,0,2,2])
    c.eq("next_page",final,8)
    c.eq("disabled_setup",replay(False)[0][0],0)

def refusal(c):
    src = c.rollback() if c.variant else c.main()
    test = function(src,"cancelled_body_releases_in_flight_slot_and_connect_failure_uses_none")
    suffix = test.split("drop(listener);",1)[1]
    role, = re.findall(r"send_once\(&mut None, &(\w+),",suffix)
    held = False
    if role=="refused":
        inorder(suffix,"TcpSocket::new_v4()", "refusing.bind(", "refusing.local_addr()", "&refused,",
                "failed.peak.load(Relaxed), 0", "drop(refusing)")
        require("refusing.listen(" not in suffix, "held observer endpoint listens")
        held = True
    else:
        require(role=="target" and "refusing" not in suffix, "unrecognized endpoint role")
    # Type/lifetime contract only. No port number, socket, request, or OS timing is used.
    inorder(function(src,"send_once"),"connect(&t.authority).await?", "s.ready()", "in_flight.start()")
    counts = [int(x) for x in re.findall(r"assert_eq!\(flight\.(?:current|peak)\.load\(Relaxed\), (\d+)\)",test)]
    c.metrics.update(held_exclusive_handles=int(held), declared_pending_cancel_peak=counts[-3:],
                     recorded_fail_peak=int(re.search(r"failed.peak.load\(Relaxed\), (\d+)",suffix)[1]))
    c.eq("exclusive_handle_at_failure_check",int(held),1)
    c.eq("declared_slot_lifecycle",counts[-3:],[1,0,1])
    c.eq("declared_fail_peak",c.metrics["recorded_fail_peak"],0)

def framing(c):
    src = c.main()
    read = function(src,"read_http_response")
    if c.variant=="eof":
        read = c.edit(read,"reader.take(length).read_to_end","reader.read_to_end")
    elif c.variant=="short":
        read = c.edit(read,"if body.len() as u64 != length {","if false {")
    bounded = "reader.take(length).read_to_end" in read
    exact = "if body.len() as u64 != length {" in read
    require(bounded or "reader.read_to_end" in read,"unrecognized read mode")
    inorder(read,"if code == 204", "return Ok((code, Vec::new()))","let length = length.ok_or_else")
    test = function(src,"http_response_completes_without_connection_close")
    def literal(name):
        s, = re.findall(r"const "+name+r': &\[u8\] = (b"(?:[^"\\]|\\.)*");',test)
        return ast.literal_eval(s)
    wires = [literal("ACK"),literal("DENIED")]
    def read_record(raw, at_eof):
        header, body = raw.split(b"\r\n\r\n",1)
        status = int(header.split(b" ",2)[1])
        if status==204:
            return 0
        length = int(re.search(br"(?i)content-length: (\d+)",header)[1])
        if not bounded and not at_eof:
            return "needs_eof"
        n = min(len(body),length) if bounded else len(body)
        return "short" if exact and n!=length else n
    live = [read_record(w,False) for w in wires]
    short = read_record(wires[1][:-1],True)
    c.metrics.update(open_stream_body_bytes=live, declared_length=33,short_body_bytes=32,truncated_outcome=short)
    c.eq("frames_complete_without_eof",live,[0,33])
    c.eq("short_body_rejected",short,"short")

def relay(c):
    src = c.rollback() if c.variant else c.main()
    body = function(src,"deny_receipt")
    inorder(body, "read_to_end(&mut tail)", "assert!(tail.is_empty()", "self.caller.shutdown(Shutdown::Write)")
    allow = re.findall(r"io::ErrorKind::(\w+)",body)
    if not allow:
        require("self.caller.shutdown(Shutdown::Write).unwrap()" in body,"unknown cleanup policy")
    def accepts(tail,error):
        return not tail and (error=="Ok" or error in allow)
    result = [accepts(b"","Ok"),accepts(b"","NotConnected"),accepts(b"","BrokenPipe"),accepts(b"x","Ok")]
    c.metrics.update(state_records=len(result),accepted=sum(result),accepted_by_state=result)
    c.eq("peer_closed_cleanup_is_accepted",result,[True,True,False,False])

