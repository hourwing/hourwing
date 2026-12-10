#[test]
fn history_authorized_namespace_returns_one_scope() {
    let mut builder = RoutingTableBuilder::new(1);
    builder.add_scope_group(
        ScopeGroupTopology::uniform(
            ScopeGroupId::SHARED,
            1,
            1,
            &[NodeId(1), NodeId(2)],
            Epoch(1),
            TabletSeq(1),
        )
        .unwrap(),
    );
    builder
        .register_scope(
            RouteKey::parse_user_key("demo:one").unwrap(),
            ScopeId(10),
            ScopePlacement::shared_k2(),
        )
        .unwrap();
    let snapshot = builder.build().unwrap();
    let mut auth = AuthPolicy::strict();
    auth.register_token(
        "fixture",
        TokenPrincipal::new(
            "demo",
            vec![ScopeGrant::namespace_wildcard("demo", AccessMode::Read).unwrap()],
        ),
    );
    let granted = auth
        .authorize_read(
            &QueryScopeRequest::NamespaceWildcard("demo".into()),
            Some("fixture"),
            &snapshot,
        )
        .expect("granted namespace");
    assert_eq!(granted.authorized_scopes, vec![ScopeId(10)]);
    assert_eq!(granted.passthrough_scope_org_id.as_deref(), Some("demo"));
}
