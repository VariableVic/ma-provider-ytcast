//! How the phone's list maps onto Music Assistant's queue, which holds only a part of it: the
//! songs from where playback started up to a window ahead.

/// One song of the list that was handed to Music Assistant.
#[derive(Debug, Clone, PartialEq)]
struct Entry {
    video: String,
    /// Music Assistant's id of the queue item; None when it could not play this song
    item: Option<String>,
}

/// `entries[k]` is song `base + k` of the phone's list.
#[derive(Debug, Default)]
pub struct Queue {
    base: usize,
    entries: Vec<Entry>,
    /// items that left the list but may still be next in line in Music Assistant
    dropped: Vec<String>,
}

#[derive(Debug, PartialEq)]
pub enum Place {
    /// at this index in the phone's list
    At(usize),
    /// removed from the list, played anyway
    Dropped,
    /// not from us
    Foreign,
}

#[derive(Debug, PartialEq)]
pub enum Tail {
    /// what is lined up still fits
    Fits,
    /// more songs follow: they take the place of what is lined up
    Replace,
    /// nothing follows: these items have to go
    Remove(Vec<String>),
}

impl Queue {
    /// Playback starts afresh with this song.
    pub fn restart(&mut self, index: usize, video: &str, item: String) {
        *self = Queue { base: index, ..Queue::default() };
        self.push(video, Some(item));
    }

    pub fn clear(&mut self) {
        *self = Queue::default();
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn push(&mut self, video: &str, item: Option<String>) {
        self.entries.push(Entry { video: video.into(), item });
    }

    /// Index in the list of the first song Music Assistant does not have yet.
    pub fn end(&self) -> usize {
        self.base + self.entries.len()
    }

    pub fn items(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().filter_map(|e| e.item.as_deref()).chain(self.dropped.iter().map(String::as_str))
    }

    pub fn place(&self, item: &str) -> Place {
        match self.entries.iter().position(|e| e.item.as_deref() == Some(item)) {
            Some(k) => Place::At(self.base + k),
            None if self.dropped.iter().any(|d| d == item) => Place::Dropped,
            None => Place::Foreign,
        }
    }

    /// The item for song `index`, when Music Assistant has it.
    pub fn item(&self, index: usize) -> Option<&str> {
        self.entries.get(index.checked_sub(self.base)?)?.item.as_deref()
    }

    /// Whether this song was tried and could not be played.
    pub fn unplayable(&self, index: usize) -> bool {
        index.checked_sub(self.base).and_then(|k| self.entries.get(k)).is_some_and(|e| e.item.is_none())
    }

    /// The list changed; the current song went from index `old` to `new`.
    pub fn follow(&mut self, old: usize, new: usize, ids: &[String]) -> Tail {
        let k = old.saturating_sub(self.base).min(self.entries.len());
        self.entries.drain(..k);
        self.base = new;
        let fits = self.entries.iter().zip(&ids[new.min(ids.len())..]).take_while(|(e, id)| e.video == **id).count();
        let gone: Vec<String> = self.entries.drain(fits..).filter_map(|e| e.item).collect();
        if gone.is_empty() {
            return Tail::Fits;
        }
        self.dropped.extend(gone.iter().cloned());
        if self.end() < ids.len() { Tail::Replace } else { Tail::Remove(gone) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(s: &str) -> Vec<String> {
        s.chars().map(String::from).collect()
    }

    /// songs c, d, e of a list; items named after them
    fn queue() -> Queue {
        let mut q = Queue::default();
        q.restart(2, "c", "C".into());
        q.push("d", None);
        q.push("e", Some("E".into()));
        q
    }

    #[test]
    fn finds_songs_both_ways() {
        let q = queue();
        assert_eq!((q.place("E"), q.place("X"), q.end()), (Place::At(4), Place::Foreign, 5));
        assert_eq!((q.item(2), q.item(3), q.item(1), q.item(9)), (Some("C"), None, None, None));
        assert!(q.unplayable(3) && !q.unplayable(2) && !q.unplayable(1) && !q.unplayable(9));
    }

    #[test]
    fn longer_list_fits() {
        let mut q = queue();
        assert_eq!(q.follow(2, 2, &ids("abcdefg")), Tail::Fits);
        assert_eq!(q.end(), 5);
        assert_eq!(q.follow(2, 4, &ids("zzabcdefg")[..]), Tail::Fits);
        assert_eq!(q.place("E"), Place::At(6));
    }

    #[test]
    fn changed_tail() {
        let mut q = queue();
        assert_eq!(q.follow(2, 2, &ids("abcxde")), Tail::Replace);
        assert_eq!((q.end(), q.place("E")), (3, Place::Dropped));
        let mut q = queue();
        assert_eq!(q.follow(2, 0, &ids("cd")), Tail::Remove(vec!["E".into()]));
        assert_eq!(q.place("C"), Place::At(0));
    }
}
