//! Which workers may take an item, given the `model` it names.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The models a worker says it serves.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelList {
    pub names: Vec<String>,
    /// It answers an error to a model it does not list. Other engines run whatever they
    /// have loaded, under any name.
    pub refuses_others: bool,
}

/// What placing items needs to know about one worker.
#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    pub ready: bool,
    /// It is given only what no other worker may take.
    pub held_back: bool,
    /// `None`: it has not said.
    pub models: Option<Arc<ModelList>>,
}

impl PartialEq for Candidate {
    /// Asked once per finished item, so lists are compared by address: a worker hands out
    /// the same one until it changes.
    fn eq(&self, other: &Self) -> bool {
        self.ready == other.ready
            && self.held_back == other.held_back
            && match (&self.models, &other.models) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (a, b) => a.is_none() && b.is_none(),
            }
    }
}

/// Workers that may take the same items.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Group {
    /// To be taken in this order: first what the fewest workers can take, because a worker
    /// that does what others could leaves undone what only it can. `None`: any item.
    pub models: Option<Vec<String>>,
    /// Indices into the fleet.
    pub workers: Vec<usize>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Placement {
    /// The workers that are ready and have something to take.
    pub groups: Vec<Group>,
    /// Models that only workers which are not ready may take.
    pub waiting: Vec<String>,
    /// One that is held back will take some of those when the time comes.
    pub in_reserve: bool,
    /// Workers that are ready and may take nothing.
    pub idle: Vec<usize>,
}

/// A [`ModelList`] that can be searched.
struct Listed<'a> {
    names: HashSet<&'a str>,
    refuses_others: bool,
}

/// Decide who may take the items naming each of `named`.
///
/// - A model some worker lists goes to the workers that list it, up or not: its items wait
///   for a worker that is down sooner than go to one that serves something else.
/// - A model nobody lists goes to any worker that might run it all the same. If every one of
///   them is known to refuse it, it goes to them anyway, and the item gets the engine's own
///   answer.
/// - A worker that has not said what it serves may take anything.
/// - So may any worker take an item that names no model (`""`).
/// - Of those, one that is held back takes what is left when the others are left out, up or
///   not.
pub(crate) fn place(named: &[String], fleet: &[Candidate]) -> Placement {
    let lists: Vec<Option<Listed>> = fleet
        .iter()
        .map(|w| {
            let list = w.models.as_ref()?;
            Some(Listed {
                names: list.names.iter().map(String::as_str).collect(),
                refuses_others: list.refuses_others,
            })
        })
        .collect();

    let mut takes: Vec<Vec<String>> = vec![Vec::new(); fleet.len()];
    let mut ready_takers: HashMap<&str, usize> = HashMap::new();
    let mut waiting = Vec::new();
    let mut in_reserve = false;
    for model in named {
        let pick = |may: &dyn Fn(&Listed) -> bool| -> Vec<usize> {
            let picked = lists.iter().enumerate();
            picked
                .filter(|(_, list)| list.as_ref().is_none_or(may))
                .map(|(w, _)| w)
                .collect()
        };
        let lists_it = |list: &Listed| list.names.contains(model.as_str());
        let mut takers = if model.is_empty() {
            pick(&|_| true)
        } else if lists.iter().flatten().any(lists_it) {
            pick(&lists_it)
        } else {
            let open = pick(&|list| !list.refuses_others);
            if open.is_empty() {
                pick(&|_| true)
            } else {
                open
            }
        };
        let could = |w: &usize| fleet[*w].ready;
        let reserved = takers.iter().any(could);
        if takers.iter().any(|&w| !fleet[w].held_back) {
            takers.retain(|&w| !fleet[w].held_back);
        }
        let ready = takers.iter().filter(|w| could(w)).count();
        ready_takers.insert(model, ready);
        if ready == 0 {
            waiting.push(model.clone());
            in_reserve |= reserved;
        }
        for w in takers {
            takes[w].push(model.clone());
        }
    }

    let mut placement = Placement {
        waiting,
        in_reserve,
        ..Placement::default()
    };
    let others = fleet.iter().any(|w| !w.held_back);
    let mut group_of: HashMap<Vec<String>, usize> = HashMap::new();
    for (w, mut models) in takes.into_iter().enumerate() {
        if !fleet[w].ready {
            continue;
        }
        if models.is_empty() && fleet[w].held_back && others {
            continue;
        }
        if models.is_empty() && !named.is_empty() {
            placement.idle.push(w);
            continue;
        }
        models.sort_by_key(|m| ready_takers[m.as_str()]);
        let g = *group_of.entry(models.clone()).or_insert_with(|| {
            placement.groups.push(Group {
                models: Some(models),
                workers: Vec::new(),
            });
            placement.groups.len() - 1
        });
        placement.groups[g].workers.push(w);
    }
    if let [everyone] = &mut placement.groups[..] {
        everyone.models.take_if(|m| m.len() == named.len());
    }
    placement
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|m| m.to_string()).collect()
    }

    fn worker(ready: bool, models: Option<&[&str]>, refuses_others: bool) -> Candidate {
        Candidate {
            ready,
            held_back: false,
            models: models.map(|m| {
                Arc::new(ModelList {
                    names: names(m),
                    refuses_others,
                })
            }),
        }
    }

    /// An engine that refuses what it does not list.
    fn strict(models: &[&str]) -> Candidate {
        worker(true, Some(models), true)
    }

    /// An engine that runs what it has, whatever it is asked for.
    fn lax(models: &[&str]) -> Candidate {
        worker(true, Some(models), false)
    }

    fn unknown() -> Candidate {
        worker(true, None, false)
    }

    fn down(mut w: Candidate) -> Candidate {
        w.ready = false;
        w
    }

    fn held_back(mut w: Candidate) -> Candidate {
        w.held_back = true;
        w
    }

    /// The workers that may take `model`, of those that are ready.
    fn takers(p: &Placement, model: &str) -> Vec<usize> {
        let mut all: Vec<usize> = p
            .groups
            .iter()
            .filter(|g| {
                g.models
                    .as_ref()
                    .is_none_or(|m| m.iter().any(|m| m == model))
            })
            .flat_map(|g| g.workers.clone())
            .collect();
        all.sort_unstable();
        all
    }

    #[test]
    fn a_model_goes_to_the_workers_that_list_it() {
        let fleet = [strict(&["a"]), strict(&["b"]), lax(&["a", "b"])];
        let p = place(&names(&["a", "b"]), &fleet);
        assert_eq!(takers(&p, "a"), [0, 2]);
        assert_eq!(takers(&p, "b"), [1, 2]);
        assert_eq!((p.waiting.len(), p.idle.len()), (0, 0));
    }

    /// What nearly every fleet is: nothing is filtered, so the queue is read as it was
    /// before there were lists.
    #[test]
    fn workers_that_can_take_everything_are_one_group_that_takes_anything() {
        for fleet in [
            [strict(&["a"]), strict(&["a", "b"])],
            [unknown(), unknown()],
            [unknown(), strict(&["a"])],
        ] {
            let p = place(&names(&["a"]), &fleet);
            let everyone = Group {
                models: None,
                workers: vec![0, 1],
            };
            assert_eq!(p.groups, [everyone]);
        }
        // Nothing is known of the items either.
        assert_eq!(place(&[], &[strict(&["a"])]).groups[0].models, None);
    }

    /// Whichever comes first in the file: the worker that serves both would share `a` with
    /// the other one, and then do all of `b` alone.
    #[test]
    fn a_worker_first_takes_what_the_fewest_others_can() {
        let (both, one) = (strict(&["a", "b"]), strict(&["a"]));
        let order = |fleet: &[Candidate]| place(&names(&["a", "b"]), fleet).groups;
        let groups = order(&[both.clone(), one.clone()]);
        assert_eq!(groups[0].models, Some(names(&["b", "a"])));
        assert_eq!(groups[1].models, Some(names(&["a"])));
        // One that is down takes nothing now.
        assert_eq!(order(&[both, down(one)])[0].models, None);
    }

    #[test]
    fn items_wait_for_the_worker_that_serves_them_while_it_is_down() {
        let p = place(
            &names(&["a", "b"]),
            &[lax(&["a"]), down(lax(&["b"])), down(unknown())],
        );
        assert_eq!(takers(&p, "a"), [0]);
        assert_eq!(p.waiting, ["b"]);
    }

    /// The names of a job for an engine that takes any name are often made up.
    #[test]
    fn a_model_nobody_lists_goes_where_it_might_run() {
        let fleet = [strict(&["a"]), lax(&["b"]), unknown()];
        assert_eq!(takers(&place(&names(&["x"]), &fleet), "x"), [1, 2]);
        // The worker not heard from may be the one that serves it.
        let p = place(&names(&["x"]), &[strict(&["a"]), down(unknown())]);
        assert_eq!(p.waiting, ["x"]);
    }

    /// A name with a typing error in it must fail, not wait for ever.
    #[test]
    fn a_model_everyone_refuses_is_sent_all_the_same() {
        let p = place(&names(&["a", "x"]), &[strict(&["a"]), strict(&["b"])]);
        assert_eq!(takers(&p, "x"), [0, 1]);
        assert!(p.waiting.is_empty());
    }

    #[test]
    fn an_item_that_names_no_model_goes_anywhere() {
        let p = place(&names(&["", "a"]), &[strict(&["a"]), strict(&["b"])]);
        assert_eq!(takers(&p, ""), [0, 1]);
        assert_eq!(takers(&p, "a"), [0]);
    }

    #[test]
    fn a_worker_held_back_takes_only_what_nobody_else_may() {
        let fleet = [strict(&["a"]), held_back(strict(&["a", "b"]))];
        let p = place(&names(&["a", "b"]), &fleet);
        assert_eq!((takers(&p, "a"), takers(&p, "b")), (vec![0], vec![1]));

        // Not even while the other one is down. But then there is somebody to wait for.
        let fleet = [down(strict(&["a"])), held_back(strict(&["a"]))];
        let p = place(&names(&["a"]), &fleet);
        assert_eq!((p.groups.len(), p.idle.len()), (0, 0));
        assert!(p.waiting == ["a"] && p.in_reserve);
        let p = place(&names(&["a"]), &[fleet[0].clone(), down(fleet[1].clone())]);
        assert!(p.waiting == ["a"] && !p.in_reserve);

        // Nothing is known of the items.
        for first in [unknown(), down(unknown())] {
            let up = first.ready;
            let p = place(&[], &[first, held_back(unknown())]);
            let taking: Vec<usize> = p.groups.into_iter().flat_map(|g| g.workers).collect();
            assert_eq!(taking, if up { vec![0] } else { vec![] });
        }
        let alone = place(&[], &[held_back(unknown())]);
        assert_eq!(alone.groups[0].workers, [0], "there is nobody else");
    }

    #[test]
    fn a_worker_nothing_is_for_is_idle() {
        let p = place(&names(&["a"]), &[lax(&["a"]), lax(&["other-name"])]);
        assert_eq!(p.idle, [1]);
        assert_eq!(takers(&p, "a"), [0]);
    }
}
