#[test]
fn history_authorized_shared_range_includes_last_owned_millisecond() {
    let nodes = [NodeId(1), NodeId(2)];
    let group =
        ScopeGroupTopology::uniform(ScopeGroupId::SHARED, 1, 1, &nodes, Epoch(1), TabletSeq(1))
            .unwrap();
    let dedicated =
        ScopeGroupTopology::uniform(ScopeGroupId(7), 1, 2, &nodes, Epoch(1), TabletSeq(1)).unwrap();
    let scope = ScopeId(10);
    let mut b = RoutingTableBuilder::new(1);
    b.add_scope_group(group);
    let route = RouteKey::parse_user_key("demo:one").unwrap();
    b.register_scope(route.clone(), scope, ScopePlacement::shared_k2())
        .unwrap();
    let snap = b
        .build()
        .unwrap()
        .promote_scope_to_dedicated(scope, dedicated, 100)
        .unwrap();
    let grant = ScopeGrant::Exact {
        key: route.clone(),
        access: AccessMode::Read,
    };
    let mut auth = AuthPolicy::strict();
    auth.register_token("fixture", TokenPrincipal::new("demo", vec![grant]));
    let granted = auth
        .authorize_read(
            &QueryScopeRequest::SingleRoute(Some(route)),
            Some("fixture"),
            &snap,
        )
        .unwrap();
    let window = TimeRange::inclusive(95, 105).unwrap();
    let old = snap.owned_time_ranges_for_tablet(
        ScopeGroupId::SHARED,
        TabletId(1),
        &granted.authorized_scopes,
        window,
    );
    assert_eq!(old, vec![TimeRange::inclusive(95, 99).unwrap()]);
}
