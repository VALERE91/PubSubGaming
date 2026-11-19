//! Topic registry: names, aliases and dedicated-server filter subscriptions. Control plane
//! only (no data path). Pure state, guarded by one async mutex in the server so that
//! registry changes and the shard commands they produce are ordered together.

use std::collections::HashMap;

use pubsub_proto::{ClientId, Reliability, TopicAlias, TopicFilter, TopicName};

/// Immutable topic attributes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicMeta {
    pub(crate) name: TopicName,
    pub(crate) reliability: Reliability,
    pub(crate) world: bool,
}

/// Result of [`Registry::create`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Created {
    /// New topic.
    New(TopicAlias),
    /// Same name and attributes already existed.
    Existing(TopicAlias),
    /// Same name with a different reliability or world-basedness.
    Mismatch,
}

#[derive(Debug)]
pub(crate) struct Registry {
    names: HashMap<TopicName, TopicAlias>,
    topics: HashMap<TopicAlias, TopicMeta>,
    last_alias: u32,
    filters: HashMap<ClientId, Vec<TopicFilter>>,
}

/// MQTT matching: `+` matches one level, a trailing `#` matches zero or more levels.
pub(crate) fn matches(filter: &TopicFilter, name: &TopicName) -> bool {
    let mut f = filter.as_str().split('/');
    let mut n = name.as_str().split('/');
    loop {
        match (f.next(), n.next()) {
            (Some("#"), _) | (None, None) => return true,
            (Some("+"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}

impl Registry {
    pub(crate) fn new() -> Self {
        Self {
            names: HashMap::new(),
            topics: HashMap::new(),
            last_alias: TopicAlias::POSITIONS.0,
            filters: HashMap::new(),
        }
    }

    /// Creates a topic, or returns the existing one if its attributes agree.
    pub(crate) fn create(
        &mut self,
        name: &TopicName,
        reliability: Reliability,
        world: bool,
    ) -> Created {
        if let Some(&alias) = self.names.get(name) {
            let meta = &self.topics[&alias];
            return if meta.reliability == reliability && meta.world == world {
                Created::Existing(alias)
            } else {
                Created::Mismatch
            };
        }
        let alias = self.next_alias();
        self.names.insert(name.clone(), alias);
        self.topics.insert(
            alias,
            TopicMeta {
                name: name.clone(),
                reliability,
                world,
            },
        );
        Created::New(alias)
    }

    /// Next free alias, never 0 (reserved) and never one in use.
    fn next_alias(&mut self) -> TopicAlias {
        loop {
            self.last_alias = self.last_alias.wrapping_add(1);
            let a = TopicAlias(self.last_alias);
            if a != TopicAlias::POSITIONS && !self.topics.contains_key(&a) {
                return a;
            }
        }
    }

    pub(crate) fn delete(&mut self, alias: TopicAlias) -> Option<TopicMeta> {
        let meta = self.topics.remove(&alias)?;
        self.names.remove(&meta.name);
        Some(meta)
    }

    pub(crate) fn get(&self, alias: TopicAlias) -> Option<&TopicMeta> {
        self.topics.get(&alias)
    }

    /// Dedicated servers with a filter matching `name`.
    // shortcut: linear scan of all filters on each CreateTopic; fine for tens of servers with a
    // few filters each. Switch to a trie if filters grow into the thousands.
    pub(crate) fn filter_subscribers(&self, name: &TopicName) -> Vec<ClientId> {
        self.filters
            .iter()
            .filter(|(_, fs)| fs.iter().any(|f| matches(f, name)))
            .map(|(&c, _)| c)
            .collect()
    }

    /// Adds a filter for `client`; returns every existing topic it matches.
    pub(crate) fn add_filter(&mut self, client: ClientId, filter: TopicFilter) -> Vec<TopicAlias> {
        let topics = self.matching(&filter);
        let fs = self.filters.entry(client).or_default();
        if !fs.contains(&filter) {
            fs.push(filter);
        }
        topics
    }

    /// Removes a filter; returns the topics no remaining filter of `client` matches.
    pub(crate) fn remove_filter(
        &mut self,
        client: ClientId,
        filter: &TopicFilter,
    ) -> Vec<TopicAlias> {
        let Some(fs) = self.filters.get_mut(&client) else {
            return Vec::new();
        };
        let Some(i) = fs.iter().position(|f| f == filter) else {
            return Vec::new();
        };
        fs.swap_remove(i);
        let rest = fs.clone();
        if rest.is_empty() {
            self.filters.remove(&client);
        }
        self.matching(filter)
            .into_iter()
            .filter(|a| !rest.iter().any(|f| matches(f, &self.topics[a].name)))
            .collect()
    }

    pub(crate) fn remove_client(&mut self, client: ClientId) {
        self.filters.remove(&client);
    }

    fn matching(&self, filter: &TopicFilter) -> Vec<TopicAlias> {
        self.topics
            .iter()
            .filter(|(_, m)| matches(filter, &m.name))
            .map(|(&a, _)| a)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(s: &str) -> TopicName {
        TopicName::new(s).unwrap()
    }

    fn f(s: &str) -> TopicFilter {
        TopicFilter::new(s).unwrap()
    }

    #[test]
    fn mqtt_matching() {
        assert!(matches(&f("a/b"), &n("a/b")));
        assert!(!matches(&f("a/b"), &n("a/b/c")));
        assert!(!matches(&f("a/b/c"), &n("a/b")));
        assert!(matches(&f("a/+/c"), &n("a/x/c")));
        assert!(!matches(&f("a/+"), &n("a/x/c")));
        assert!(matches(&f("a/#"), &n("a")));
        assert!(matches(&f("a/#"), &n("a/x/y")));
        assert!(matches(&f("#"), &n("anything/at/all")));
        assert!(!matches(&f("b/#"), &n("a/b")));
    }

    #[test]
    fn create_is_idempotent_and_detects_mismatch() {
        let mut r = Registry::new();
        let Created::New(a) = r.create(&n("x"), Reliability::Reliable, false) else {
            panic!("expected new topic");
        };
        assert_ne!(a, TopicAlias::POSITIONS);
        assert_eq!(
            r.create(&n("x"), Reliability::Reliable, false),
            Created::Existing(a)
        );
        assert_eq!(
            r.create(&n("x"), Reliability::Unreliable, false),
            Created::Mismatch
        );
        assert_eq!(
            r.create(&n("x"), Reliability::Reliable, true),
            Created::Mismatch
        );
        assert!(r.delete(a).is_some());
        assert!(
            matches!(r.create(&n("x"), Reliability::Unreliable, false), Created::New(b) if b != a)
        );
    }

    #[test]
    fn alias_allocation_skips_zero_and_live_aliases() {
        let mut r = Registry::new();
        r.last_alias = u32::MAX - 1;
        let Created::New(a) = r.create(&n("a"), Reliability::Reliable, false) else {
            panic!()
        };
        let Created::New(b) = r.create(&n("b"), Reliability::Reliable, false) else {
            panic!()
        };
        assert_eq!((a.0, b.0), (u32::MAX, 1));
    }

    #[test]
    fn filters_track_overlap() {
        let mut r = Registry::new();
        let c = ClientId(1);
        let Created::New(ab) = r.create(&n("a/b"), Reliability::Reliable, false) else {
            panic!()
        };
        let Created::New(ac) = r.create(&n("a/c"), Reliability::Reliable, false) else {
            panic!()
        };
        let mut got = r.add_filter(c, f("a/+"));
        got.sort();
        assert_eq!(got, [ab, ac]);
        assert_eq!(r.add_filter(c, f("a/b")), [ab]);
        assert_eq!(r.filter_subscribers(&n("a/z")), [c]);
        // a/b is still covered by the "a/b" filter.
        assert_eq!(r.remove_filter(c, &f("a/+")), [ac]);
        assert_eq!(r.remove_filter(c, &f("a/b")), [ab]);
        assert_eq!(r.filter_subscribers(&n("a/b")), []);
    }
}
