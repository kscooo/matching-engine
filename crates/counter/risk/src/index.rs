use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;

use super::{Key, MAX_PRICE, Marks, Proposal, SCALE, Table, View};

type Bucket = BTreeSet<(i64, Key)>;
type Edge = (u32, bool, i64);

#[derive(Default)]
pub struct Index {
    pub views: BTreeMap<Key, View>,
    pub owners: BTreeMap<u32, BTreeSet<Key>>,
    thresholds: BTreeMap<(u32, bool), Bucket>,
    edges: BTreeMap<Key, Vec<Edge>>,
    dirty: BTreeSet<Key>,
    waiting: BTreeMap<u32, BTreeSet<Key>>,
}

impl Index {
    fn reset(&mut self, key: Key) {
        for (id, down, price) in self.edges.remove(&key).unwrap_or_default() {
            self.thresholds
                .entry((id, down))
                .or_default()
                .remove(&(price, key));
        }
        for leg in &self.views[&key].legs {
            if let Some(set) = self.waiting.get_mut(&leg.contract_id) {
                set.remove(&key);
            }
        }
    }

    pub fn replace(&mut self, user_id: u64, views: Vec<View>) {
        let range = (user_id, 0)..=(user_id, u32::MAX);
        while let Some((&key, _)) = self.views.range(range.clone()).next() {
            self.reset(key);
            self.dirty.remove(&key);
            for leg in self.views.remove(&key).unwrap().legs {
                self.owners.entry(leg.contract_id).or_default().remove(&key);
            }
        }
        for view in views {
            let key = view.key();
            for l in &view.legs {
                self.owners.entry(l.contract_id).or_default().insert(key);
            }
            self.dirty.insert(key);
            self.views.insert(key, view);
        }
    }

    pub fn moved(&mut self, id: u32, value: i64) {
        if let Some(keys) = self.waiting.remove(&id) {
            self.dirty.extend(keys);
        }
        if let Some(b) = self.thresholds.get(&(id, true)) {
            self.dirty
                .extend(b.range((value, (0, 0))..).rev().map(|x| x.1));
        }
        if let Some(b) = self.thresholds.get(&(id, false)) {
            self.dirty
                .extend(b.range(..=(value, (u64::MAX, u32::MAX))).map(|x| x.1));
        }
    }

    pub fn scan(&mut self, table: &Table, params: u32, prices: &Marks) -> Result<Vec<Proposal>> {
        let mut plans = vec![];
        for key in std::mem::take(&mut self.dirty) {
            self.reset(key);
            let v = &self.views[&key];
            if let Some(leg) = v.legs.iter().find(|l| !prices.contains_key(&l.contract_id)) {
                self.waiting.entry(leg.contract_id).or_default().insert(key);
                continue;
            }
            if let Some(p) = v.solve(table, params, prices)? {
                plans.push(p);
                self.dirty.insert(key);
                continue;
            }
            if v.round.is_some() || v.legs.is_empty() {
                continue;
            }
            let mut edges = vec![];
            if v.scope != 0 {
                let l = &v.legs[0];
                let down = l.lots > 0;
                if let Some(price) = v.boundary(table, !v.warned)? {
                    edges.push((l.contract_id, down, price));
                }
                if v.warned
                    && let Some(price) = v.boundary(table, true)?
                {
                    edges.push((l.contract_id, !down, price + l.lots.signum()));
                }
            } else {
                let h = v.health(table, prices)?;
                let slack = h.cushion(false).min(h.cushion(true).abs()).max(1);
                let count = v.legs.len() as i128;
                for l in &v.legs {
                    let move_cost = 4 * count * i128::from(SCALE) * i128::from(l.lots.abs());
                    let distance = (slack / move_cost).clamp(1, i128::from(MAX_PRICE) + 1) as u64;
                    let bucket = 1i64 << distance.ilog2();
                    let value = prices[&l.contract_id].value;
                    edges.push((l.contract_id, true, value - bucket));
                    edges.push((l.contract_id, false, value + bucket));
                }
            }
            for &(id, down, price) in &edges {
                self.thresholds
                    .entry((id, down))
                    .or_default()
                    .insert((price, key));
            }
            self.edges.insert(key, edges);
        }
        Ok(plans)
    }
}
