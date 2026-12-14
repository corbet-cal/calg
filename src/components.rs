//! Which collections can hold events (S5): the answer of a PROPFIND for `supported-calendar-component-set`.
//!
//! A reminders list (VTODO only), a notes collection or any other calendar that cannot hold a VEVENT is not
//! synced. A collection is left out only when the server NAMES a set of components and VEVENT is not in it; a
//! server that does not report the property (a 404 property status, an empty answer) keeps its collection:
//! what the server does not say is not guessed.

use roxmltree::Document;

const CALDAV: &str = "urn:ietf:params:xml:ns:caldav";

/// The body of the PROPFIND (Depth 0).
pub const REQUEST: &str = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\
<D:propfind xmlns:D=\"DAV:\" xmlns:C=\"urn:ietf:params:xml:ns:caldav\"><D:prop>\
<C:supported-calendar-component-set/></D:prop></D:propfind>";

/// `Some(true)` the collection can hold events, `Some(false)` the server names components and VEVENT is not one,
/// `None` the answer does not say.
pub fn holds_events(multistatus: &str) -> Option<bool> {
    let doc = Document::parse(multistatus).ok()?;
    for propstat in doc
        .descendants()
        .filter(|n| n.has_tag_name(("DAV:", "propstat")))
    {
        // a property under a refusing status (404: not found) says nothing
        let status_ok = propstat
            .children()
            .find(|n| n.has_tag_name(("DAV:", "status")))
            .and_then(|n| n.text())
            .is_some_and(|t| {
                t.split_whitespace()
                    .nth(1)
                    .is_some_and(|c| c.starts_with('2'))
            });
        if !status_ok {
            continue;
        }
        if let Some(set) = propstat
            .descendants()
            .find(|n| n.has_tag_name((CALDAV, "supported-calendar-component-set")))
        {
            let names: Vec<String> = set
                .children()
                .filter(|n| n.has_tag_name((CALDAV, "comp")))
                .filter_map(|n| n.attribute("name").map(str::to_ascii_uppercase))
                .collect();
            if names.is_empty() {
                return None;
            }
            return Some(names.iter().any(|n| n == "VEVENT"));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(prop: &str, status: &str) -> String {
        format!(
            "<?xml version=\"1.0\"?><D:multistatus xmlns:D=\"DAV:\" xmlns:C=\"{CALDAV}\"><D:response>\
             <D:href>/cal/x/</D:href><D:propstat><D:prop>{prop}</D:prop><D:status>{status}</D:status>\
             </D:propstat></D:response></D:multistatus>"
        )
    }

    #[test]
    fn events_reminders_and_what_is_not_said() {
        let ok = "HTTP/1.1 200 OK";
        let set = |c: &str| {
            format!("<C:supported-calendar-component-set>{c}</C:supported-calendar-component-set>")
        };
        assert_eq!(
            holds_events(&ms(&set("<C:comp name=\"VEVENT\"/>"), ok)),
            Some(true)
        );
        assert_eq!(
            holds_events(&ms(
                &set("<C:comp name=\"VEVENT\"/><C:comp name=\"VTODO\"/>"),
                ok
            )),
            Some(true)
        );
        assert_eq!(
            holds_events(&ms(&set("<C:comp name=\"vevent\"/>"), ok)),
            Some(true)
        );
        assert_eq!(
            holds_events(&ms(&set("<C:comp name=\"VTODO\"/>"), ok)),
            Some(false)
        );
        assert_eq!(
            holds_events(&ms(&set("<C:comp name=\"VJOURNAL\"/>"), ok)),
            Some(false)
        );
        // not said: an empty element, a 404 property, no property, not XML
        assert_eq!(
            holds_events(&ms("<C:supported-calendar-component-set/>", ok)),
            None
        );
        assert_eq!(
            holds_events(&ms(
                &set("<C:comp name=\"VTODO\"/>"),
                "HTTP/1.1 404 Not Found"
            )),
            None
        );
        assert_eq!(holds_events(&ms("", ok)), None);
        assert_eq!(holds_events("<html>no</html>"), None);
        assert_eq!(holds_events(""), None);
    }

    #[test]
    fn another_prefix_and_a_default_namespace_read_the_same() {
        let body = "<multistatus xmlns=\"DAV:\"><response><href>/c/</href><propstat><prop>\
            <supported-calendar-component-set xmlns=\"urn:ietf:params:xml:ns:caldav\">\
            <comp name=\"VTODO\"/></supported-calendar-component-set></prop>\
            <status>HTTP/1.1 200 OK</status></propstat></response></multistatus>";
        assert_eq!(holds_events(body), Some(false));
    }
}
