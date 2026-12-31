use super::*;

// Pointer identity also detects reuse of an earlier request's extensions on the same path.
#[derive(Debug)]
pub(super) struct RequestMarker;

impl RequestMarker {
    pub(super) fn attach(name: ObjectName, options: &mut GetOptions) -> Option<Arc<Self>> {
        for tags in options.if_match.iter().chain(&options.if_none_match) {
            ephyra::classify(tags.contains("v1,"), "quoted comma condition");
            ephyra::classify(
                tags.contains("v1,") && tags.contains(", "),
                "quoted comma list",
            );
        }
        if name == ObjectName::Third {
            return None;
        }
        let marker = Arc::new(Self);
        options.extensions.insert(Arc::clone(&marker));
        Some(marker)
    }

    pub(super) fn check(
        expected: Option<&Arc<Self>>,
        events: &[RecordedGet],
        entry: Option<&TrackedEntry>,
        head: bool,
        unconditional: bool,
        requires_head: bool,
    ) {
        for event in events {
            let actual = event.options.extensions.get::<Arc<Self>>();
            let Some(expected) = expected else {
                assert!(actual.is_none());
                continue;
            };
            assert!(
                actual.is_some_and(|actual| Arc::ptr_eq(actual, expected)),
                "lost extension on {:?}",
                event.options
            );
            if !event.options.head {
                ephyra::label("extension on GET");
                continue;
            }
            ephyra::label("extension on HEAD");
            if unconditional {
                ephyra::classify(!head && entry.is_none(), "extension on cold HEAD");
                ephyra::classify(
                    head && !requires_head && entry.is_some_and(|e| !e.has_attributes),
                    "extension on attribute refresh",
                );
                ephyra::classify(
                    !head && requires_head && entry.is_some_and(|e| e.has_attributes),
                    "extension on EOF refresh",
                );
            }
        }
    }
}
