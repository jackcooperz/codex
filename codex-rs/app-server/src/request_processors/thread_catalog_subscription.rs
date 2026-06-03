use super::thread_processor::ThreadListFilters;
use super::*;

#[derive(Clone)]
pub(crate) struct ThreadCatalogSubscriptions {
    outgoing: Arc<OutgoingMessageSender>,
    subscriptions: Arc<Mutex<HashMap<CatalogSubscriptionKey, ThreadListFilters>>>,
}

#[derive(Eq, Hash, PartialEq)]
struct CatalogSubscriptionKey {
    connection_id: ConnectionId,
    subscription_id: String,
}

impl ThreadCatalogSubscriptions {
    pub(crate) fn new(outgoing: Arc<OutgoingMessageSender>) -> Self {
        Self {
            outgoing,
            subscriptions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(super) async fn subscribe(
        &self,
        connection_id: ConnectionId,
        subscription_id: String,
        filters: ThreadListFilters,
    ) -> ThreadCatalogSubscribeResponse {
        let key = CatalogSubscriptionKey {
            connection_id,
            subscription_id,
        };
        self.subscriptions.lock().await.insert(key, filters);
        ThreadCatalogSubscribeResponse {}
    }

    pub(super) async fn unsubscribe(
        &self,
        connection_id: ConnectionId,
        params: ThreadCatalogUnsubscribeParams,
    ) -> ThreadCatalogUnsubscribeResponse {
        self.subscriptions
            .lock()
            .await
            .remove(&CatalogSubscriptionKey {
                connection_id,
                subscription_id: params.subscription_id,
            });
        ThreadCatalogUnsubscribeResponse {}
    }

    pub(super) async fn connection_closed(&self, connection_id: ConnectionId) {
        self.subscriptions
            .lock()
            .await
            .retain(|key, _| key.connection_id != connection_id);
    }

    pub(super) async fn publish_thread_summary(&self, thread: ThreadSummary) {
        let notifications = {
            let subscriptions = self.subscriptions.lock().await;
            subscriptions
                .iter()
                .filter(|&(_, filters)| filters.matches(&thread))
                .map(|(key, _)| {
                    (
                        key.connection_id,
                        ServerNotification::ThreadCatalogChanged(
                            ThreadCatalogChangedNotification {
                                subscription_id: key.subscription_id.clone(),
                                thread: thread.clone(),
                            },
                        ),
                    )
                })
                .collect::<Vec<_>>()
        };

        for (connection_id, notification) in notifications {
            self.outgoing
                .send_server_notification_to_connections(&[connection_id], notification)
                .await;
        }
    }
}

impl ThreadListFilters {
    fn matches(&self, thread: &ThreadSummary) -> bool {
        let ThreadListFilters {
            model_providers,
            source_kinds,
            archived,
            cwd_filters,
            search_term,
            use_state_db_only: _,
        } = self;

        let model_provider_matches = match model_providers {
            Some(providers) if providers.is_empty() => true,
            Some(providers) => providers
                .iter()
                .any(|provider| provider == &thread.model_provider),
            None => true,
        };
        let archived_matches = *archived == thread.archived_at.is_some();
        let cwd_matches = cwd_filters.as_ref().is_none_or(|expected_cwds| {
            expected_cwds.iter().any(|expected_cwd| {
                path_utils::paths_match_after_normalization(thread.cwd.as_path(), expected_cwd)
            })
        });
        let core_source = thread.source.clone().into();
        let (allowed_sources, source_kind_filter) = compute_source_filters(source_kinds.clone());
        let source_matches = source_kind_filter.as_ref().map_or_else(
            || allowed_sources.contains(&core_source),
            |filter| source_kind_matches(&core_source, filter),
        );
        let search_matches = search_term.as_ref().is_none_or(|search_term| {
            let search_term = search_term.trim();
            search_term.is_empty()
                || thread
                    .preview
                    .to_lowercase()
                    .contains(&search_term.to_lowercase())
                || thread
                    .name
                    .as_ref()
                    .is_some_and(|name| name.to_lowercase().contains(&search_term.to_lowercase()))
        });

        model_provider_matches
            && archived_matches
            && cwd_matches
            && source_matches
            && search_matches
    }
}
