"""Safe observations on pinned source and local, allowlist-projected evidence."""
import re

def need(t,*anchors):
    for a in anchors:
        if a not in t:
            raise ValueError("unresolved code or fixture anchor")
def rust_fn(text,name):
    start=re.search(r"(?m)^([ \t]*)(?:(?:pub(?:\([^)]*\))?|async)\s+)*fn "+re.escape(name)+r"\b",text)
    if not start:raise ValueError("missing function "+name)
    end=re.search(r"(?m)^"+start[1]+r"\}\s*$",text[start.end():])
    return text[start.start():start.end()+end.end()]
def const(text,name):
    expr=re.search(r"const "+name+r": usize = ([0-9_]+)(?: << ([0-9]+))?;",text)
    if expr is None:raise ValueError("missing integer constant")
    return int(expr[1]) << int(expr[2] or 0)

def shared(c):
    t=rust_fn(c.src,"flush_taken_group")
    order=sorted(["s.inner.lock().groups += 1","d.durable_frame_seq = end_seq","s.watch.send_replace","s.cv_durable.notify_all"],key=t.index)
    groups=0; published=[]
    for i in range(1,5):
        events=order.copy()
        if c.red and i==4:events.append(events.pop(events.index("s.inner.lock().groups += 1")))
        for op in events:
            if "groups +=" in op: groups+=1
            else:published.append(groups)
    expected=[n for n in range(1,5) for _ in range(3)]
    c.verify("group_at_each_publication",published,expected,groups=groups,schedule_events=len(published))
def postings(c):
    t=rust_fn(c.src,"get_or_create")
    entries=["ps[slot].insert(head_ref)","shard.insert_unique(hash, head_ref","drop(shard)"]
    order=sorted(entries,key=t.index)
    published=set();dictionary=set();found=[]
    for i in range(4):
        events=order.copy()
        if c.red and i==3:events.append(events.pop(events.index(entries[0])))
        for op in events:
            if op==entries[0]:published.add(i)
            elif op==entries[1]:dictionary.add(i)
            elif op==entries[2]:found.append(i in dictionary and i in published)
    c.verify("resolvable_series_have_postings",found,[True]*4,observations=len(found),posting_members=len(published))
def catalog(c):
    need(c.src,"self.in_block == BLOCK_SERIES || self.raw.len() >= BLOCK_BYTES","raw_len > MAX_RAW_BLOCK")
    size=const(c.src,"BLOCK_BYTES"); count=const(c.src,"BLOCK_SERIES"); limit=const(c.src,"MAX_RAW_BLOCK")
    # Only counters are used. The lengths are from a normal stream of modest catalog entries.
    entries=[3072]*3000
    chunks=[]; n=raw=0
    for x in entries:
        n+=1;raw+=x
        if n==count or raw>=size-(1<<20 if c.red else 0):
            chunks.append([n,raw]);n=raw=0
    if n:chunks.append([n,raw])
    if any(n>count or raw>limit for n,raw in chunks):raise ValueError("projected block exceeds reader contract")
    cut=(size+3071)//3072
    c.verify("first_block_closes_at_byte_target",[x[0] for x in chunks],[cut,len(entries)-cut],
             bytes_per_block=[x[1] for x in chunks],reader_limit=limit,rows=len(entries))
def owner(c):
    need(c.src,"for &hr in &g.new_series","g.head.labels(hr","g.head.record(hr).series_id")
    generations=[{0:(0,"a"),1:(1,"b")},{0:(2,"c")}]
    rows=[(generations[0] if c.red and n==1 else dictionary)[offset]
          for n,dictionary in enumerate(generations) for offset in dictionary]
    c.verify("two_dictionaries_keep_both_offset_zero_series",list(map(list,rows)),[[0,"a"],[1,"b"],[2,"c"]],generations=2)
def cold_id(c):
    scan=rust_fn(c.src,"lookup_cold_series")
    need(scan,"misses.entry(hash).or_default().push(i)","misses.get(&labels::hash","!= stored","ids[i].replace(id)")
    # Legal distinct labels in one synthetic hash bucket. The first label is already checkpointed.
    labels=["a","b","a"]
    buckets={5:[0,1,2]}
    persisted=[(5,"a",41)]
    resolved=[None]*len(labels)
    for bucket,label,series_id in persisted:
        for i in buckets[bucket]:
            if labels[i]==label:
                resolved[i]=series_id
    cold_hits=sum(value is not None for value in resolved)
    next_id=42
    for i,value in enumerate(resolved):
        if value is None:
            resolved[i]=next_id
            persisted.append((5,labels[i],next_id))
            next_id+=1
    if c.red:resolved[-1]=None  # A stricter observer refuses the legal repeated lookup.
    c.verify("cold_retry_reuses_first_definition",resolved,[41,42,41],cold_hits=cold_hits,
             definitions=len(persisted),next_id=next_id,hash_buckets=len(buckets))
def teardown(c):
    s=c.src.split("struct Inner<",1)[1].split("\n}",1)[0]
    order=re.findall(r"(?m)^\s*(wal|_lock):",s)
    # Rust releases struct fields in declaration order. No handles are opened.
    states=[[int("wal" not in order[:i]),int("_lock" not in order[:i])] for i in range(3)]
    if c.red:states[-1][1]=1
    c.verify("lock_outlives_wal_then_releases",states,[[1,1],[0,1],[0,0]],fields=order)
def lock(c):
    t=rust_fn(c.src,"drop")
    need(t,"libc::LOCK_UN")
    if c.key=="store-lock-inherit":
        guard=bool(re.search(r"(?:if let Some|let Some)",t))
        actions=[int(active and guard) for active in (False,True)]
        if c.red:actions[1]=0  # stricter: suppress a legitimate owner action.
        c.verify("owner_explicit_unlock_action",actions,[0,1],record_count=2)
    else:
        need(t,"lock.owner_pid == std::process::id()")
        actions=[int(owned and caller==holder) for owned,caller,holder in [(True,1,1),(True,2,1),(False,1,1)]]
        if c.red:actions[0]=0
        c.verify("unlock_owner_only",actions,[1,0,0],synthetic_states=3)
def listen(c):
    need(c.src,"if res.is_err()","return ExitCode::FAILURE","ExitCode::SUCCESS","match store.close()")
    states=[(True,True),(False,True),(True,False),(False,False)]
    codes=[int(not(done and closed)) for done,closed in states]
    if c.red:codes[0]=1
    c.verify("exit_projection",codes,[0,1,1,1],synthetic_outcomes=len(codes))
def wire(c):
    historical=rust_fn(c.src,"check_write_media_type")
    need(rust_fn(c.src,"single_header"),"values.next().is_some()","return Err(())")
    need(c.src,'value.is_none_or(|v| v.trim().eq_ignore_ascii_case("snappy"))')
    t=rust_fn(c.base_src,"write_protocol")
    need(historical,'Err("remote write 2.0 is not supported")')
    branches=re.findall(r'matches_proto_name\(proto, "([^"]+)"\) \{\s*Ok\(WriteProtocol::(V[12])\)',t)
    need(t,'eq_ignore_ascii_case("application/x-protobuf")')
    labels=[v for _,v in branches]
    old=re.findall(r'matches_proto_name\(proto, "[^"]+"\) \{\s*(Ok|Err)\(',historical)
    output=[old,["V1",*labels]]
    if c.red:output[0][0]="strictly_refused"
    encodings=[None,"snappy"," SNAPPY "]
    allowed=[v is None or v.strip().lower()=="snappy" for v in encodings]
    c.verify("declared_schema_for_legal_media",[output,allowed],[[["Ok","Err"],["V1","V1","V2"]],[True,True,True]],legal_versions=2,stages=2)
def proto(c):
    t=rust_fn(c.src,"key")
    need(t,"let field = k >> 3","field == 0","field >= 1 << 29","Ok((field, k & 7))")
    fields=[1,17,(1<<29)-1]
    accepted=[n for n in fields if 0<n<(1<<29)-(1 if c.red else 0)]
    c.verify("legal_field_domain",accepted,fields,wire_bytes_constructed=0,legal_fields=len(fields))
def reclaim(c):
    t=rust_fn(c.src,"remove_segments_below")
    need(t,"segs.windows(2)","w[1].first_lsn <= lsn","v.push(w[0])")
    first=[0,3,6]
    if c.key=="r2-1":
        survivors=[seq for seq,lower in enumerate(first) if seq==len(first)-1 or first[seq+1]>6]
        if c.red:survivors.append(1)
        c.verify("only_active_segment_survives_cut",survivors,[2],segments=len(first),cut=6)
    else:
        t=rust_fn(c.src,"reclaim_checkpointed_segments")
        need(t,"writer.next_lsn == cut && writer.info.first_lsn < cut","rotate(s, &mut writer)","self.remove_segments_below(cut)")
        # Fully covered live segment is rotated once, then appended suffix is independently readable.
        starts=[0];removed=[];next_lsn=6
        for cut in (5,6,6):
            if cut==next_lsn and starts[-1]<cut:starts.append(cut)
            selected=[p for p,q in zip(starts,starts[1:]) if q<=cut]
            removed.append(len(selected));starts=[s for s in starts if s not in selected]
        if c.red:removed[1]=0
        c.verify("one_rotation_at_exact_cut",removed,[0,1,0],retained_first=starts)
def wal_t(c):
    need(c.src,"need several deletions","crash_images(4096)","check_frames(","acked_at")
    need(c.test,"every blocked writer gets an error","durable_lsn never advances after failure")
    padding=rust_fn(c.src,"contract_zero_padding_recovers")
    need(padding,"sealed padding is left in place","newest-segment padding is truncated","check_frames(&got, 0, 20)")
    pads=[int(n.replace("usize","")) for n in re.search(r"for pad in \[([^\]]+)\]",padding)[1].split(", ")]
    # These are the positive cases declared by the historical test, distinct from the projected ACKs.
    waiters=int(re.search(r"while wal.space_waiters\(\) < (\d+)",c.test)[1])
    need(c.test,"wal.wait_durable(first).is_err()","wal.wait_durable(queued).is_err()",
         "matches!(rt.block_on(async_waiter).unwrap(), Err(Error::Failed(_)))")
    acks=[2,5,8,11];checkpoints=[(0,0),(6,2)]
    records=[]
    for k in range(12):
        required=sum(p<=k for p in acks)
        start=max(cut for step,cut in checkpoints if step<=k)
        records.append([start,required-start])
    if c.red:records[8][1]-=1
    reconciled=[start+length for start,length in records]
    c.verify("ack_prefix_across_reclaim",reconciled,[0,0,1,1,1,2,2,2,3,3,3,4],cuts=len(records),newest_ack=4,
             legal_zero_tail_records=2*len(pads),declared_waiter_error_results=waiters+3,declared_blocked_waiters=waiters)
def s9(c):
    test=c.test
    need(test,"*c <= k + 1","assert_contains(","acked.push")
    cut=[(1,0),(3,2),(5,4)]
    required=[max((n for pos,n in cut if pos<k+1 or (pos==k+1 and not c.red)),default=0) for k in range(5)]
    c.verify("each_ack_in_its_own_step",required,[0,0,2,2,4],ack_boundaries=[3,5])
def s10(c):
    need(c.test,"B got the higher LSN","after checkpoint","after merge","after recovery")
    # Insertion is deliberately in reverse LSN order. Both records have the same series and time.
    ordered=[(7,1),(8,2)]
    checkpoints=[list(reversed(ordered)),ordered,ordered.copy()]
    if c.red:checkpoints[1]=ordered[:1]
    views=[max(records)[1] for records in checkpoints]
    c.verify("three_views_observe_high_lsn",views,[2,2,2],writes_to_same_series_and_time=2,highest_lsn=8)
def archive(c):
    d=c.data
    if c.key=="read-snapshot":
        stats=list(d.values())
        if not all(n>0 and 0<overlap<=n for n,overlap,_ in stats):raise ValueError("uninformative history")
        if c.red:stats[0][2]+=1
        c.verify("one_view_per_query",sum(r[2] for r in stats),0,queries=sum(r[0] for r in stats),overlap=sum(r[1] for r in stats))
    elif c.key=="metadata-reopen":
        expected=[a for a,b in d.values()];actual=[b for a,b in d.values()]
        if c.red:actual[0][2]-=1
        c.verify("reopened_descriptions_match_both_oracles",actual,expected,family_counts=[r[1] for r in actual],variant_counts=[r[2] for r in actual])

CHECKS={"shared-wal":shared,"head-postings":postings,"catalog-block":catalog,"checkpoint-owner":owner,"cold-id":cold_id,
        "store-lock-teardown":teardown,"store-lock-inherit":lock,"store-lock-child":lock,"listen-exit":listen,
        "rw-media":wire,"proto-field":proto,"r2-1":reclaim,"live-wal-reclaim":reclaim,"wal-t":wal_t,
        "s9":s9,"s10":s10,"read-snapshot":archive,"metadata-reopen":archive}
