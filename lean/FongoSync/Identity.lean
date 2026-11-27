import FongoSync.RunModel

/-!
# Identity keys

`model::unmerged_identities` asked of `model::view`: the pairs of shown rows of one collection
that agree, non-null, on every field of one of its identity keys. A replica that sees such a pair
aliases it. Here: what that list is, that it depends only on the set of changes, that recording
a pair as one entity joins its two groups, and that recording pairs one after another ends.

Of the pairs reported, which is recorded first can decide what ends merged: merging two groups
shows the winners among both, which can stop agreeing with a third group that agreed with one of
them. `lean/Cases.lean` and `crates/core/examples/view_cases.rs` print such a case.
-/

namespace FongoSync.Full

open Std

set_option linter.unusedSectionVars false

/-- A row's value for a field. The Rust row is a map each field is inserted into in turn, so of
two entries for one name the later counts; a schema that `Restricted` accepts gives none. -/
def fieldValue (row : Row) (f : String) : Option Value :=
  (row.reverse.find? (·.1 == f)).map (·.2)

/-- Rows `ra` and `rb` agree on identity key `key`: each of its fields holds in both one value,
and that value is not null. -/
def agreesOn (ra rb : Row) (key : List String) : Bool :=
  key.all fun f =>
    match fieldValue ra f, fieldValue rb f with
    | some x, some y => x != .null && x == y
    | _, _ => false

/-- Every pair of a list's entries, the earlier first, in the order two nested loops meet them. -/
def pairsOf {α : Type} : List α → List (α × α)
  | [] => []
  | x :: xs => xs.map (x, ·) ++ pairsOf xs

/-- `unmerged_identities`: for each collection in schema order, the pairs of its shown rows, in
ascending order of gid, whose rows agree on one of its identity keys, as (collection, smaller gid,
larger gid). `gs` lists ascending the gids a row may be shown at. -/
def unmergedIn (sc : Schema) (rows : String → Gid → Option Row) (gs : List Gid) :
    List (String × Gid × Gid) :=
  sc.collections.flatMap fun c =>
    (pairsOf (gs.filterMap fun r => (rows c.name r).map (r, ·))).filterMap fun pq =>
      if c.identityKeys.any (agreesOn pq.1.2 pq.2.2) then some (c.name, pq.1.1, pq.2.1) else none

/-- **The unmerged identities** of the view of `cs`. -/
noncomputable def unmerged (sc : Schema) (cs : List (Change Value)) : List (String × Gid × Gid) :=
  unmergedIn sc (view sc cs) (gids sc (candidates sc cs))

/-- The unmerged identities, computed. -/
def runUnmerged (sc : Schema) (cs : List (Change Value)) : List (String × Gid × Gid) :=
  unmergedIn sc (runView sc cs) (gids sc (candidates sc cs))

/-- `x` records that `a` and `b` of collection `coll` are one entity: an alias from either to
the other, at a clock the text form holds. -/
def Records (coll : String) (a b : Gid) (x : Change Value) : Prop :=
  x.collection = coll ∧ x.field = ALIAS ∧ x.clock.encodable ∧
    (x.gid = b ∧ x.value = .ref a ∨ x.gid = a ∧ x.value = .ref b)

/-- `x` records one of the pairs that `unmerged sc cs` reports. -/
def RecordsUnmerged (sc : Schema) (cs : List (Change Value)) (x : Change Value) : Prop :=
  ∃ coll a b, (coll, a, b) ∈ unmerged sc cs ∧ Records coll a b x

/-- `xs`, latest first, are records made one after another from `cs`, each of a pair unmerged
when it is made. -/
def RecordedFrom (sc : Schema) (cs : List (Change Value)) : List (Change Value) → Prop
  | [] => True
  | x :: xs => RecordedFrom sc cs xs ∧ RecordsUnmerged sc (xs ++ cs) x

/-- How many groups the gids of `cs` fall into: the gids that are their group's canonical gid. -/
noncomputable def groupCount (sc : Schema) (cs : List (Change Value)) : Nat :=
  ((gids sc (candidates sc cs)).filter fun g => decide (canon sc (candidates sc cs) g = g)).length

/-! ## The list, computed, and as a set of pairs -/

theorem runUnmerged_eq (sc : Schema) (cs : List (Change Value)) :
    runUnmerged sc cs = unmerged sc cs := by
  unfold runUnmerged unmerged
  rw [runView_eq_view]

theorem unmerged_eq_of_mem_iff (sc : Schema) {cs₁ cs₂ : List (Change Value)}
    (same : ∀ c, c ∈ cs₁ ↔ c ∈ cs₂) : unmerged sc cs₁ = unmerged sc cs₂ := by
  have hc : ∀ c, c ∈ candidates sc cs₁ ↔ c ∈ candidates sc cs₂ := fun c => by
    simp [candidates, same]
  unfold unmerged
  rw [view_eq_of_mem_iff sc same, gids_eq sc hc]

theorem mem_pairsOf {α : Type} {R : α → α → Prop} (asym : ∀ p q, R p q → ¬ R q p)
    {l : List α} (sorted : l.Pairwise R) {p q : α} :
    (p, q) ∈ pairsOf l ↔ p ∈ l ∧ q ∈ l ∧ R p q := by
  induction l with
  | nil => simp [pairsOf]
  | cons x xs ih =>
    obtain ⟨hx, hs⟩ := List.pairwise_cons.mp sorted
    simp only [pairsOf, List.mem_append, List.mem_map, Prod.mk.injEq, ih hs, List.mem_cons]
    constructor
    · rintro (⟨q', hq, rfl, rfl⟩ | ⟨hp, hq, hr⟩)
      · exact ⟨.inl rfl, .inr hq, hx _ hq⟩
      · exact ⟨.inr hp, .inr hq, hr⟩
    · rintro ⟨hp | hp, hq | hq, hr⟩
      · subst hp; subst hq; exact absurd hr (fun h => asym _ _ h h)
      · exact .inl ⟨q, hq, hp.symm, rfl⟩
      · subst hq; exact absurd (hx _ hp) (asym _ _ hr)
      · exact .inr ⟨hp, hq, hr⟩

theorem agreesOn_iff (ra rb : Row) (key : List String) :
    agreesOn ra rb key = true ↔
      ∀ f ∈ key, ∃ v, v ≠ .null ∧ fieldValue ra f = some v ∧ fieldValue rb f = some v := by
  unfold agreesOn
  simp only [List.all_eq_true]
  apply forall_congr'; intro f; apply imp_congr_right; intro _
  cases fieldValue ra f <;> cases fieldValue rb f <;> simp
  rintro rfl; exact Iff.rfl

/-- What a shown row needs: its collection is declared, its gid belongs to it, and it is the
canonical gid of a group. -/
theorem view_some {sc : Schema} {cs : List (Change Value)} {coll : String} {r : Gid} {row : Row}
    (h : view sc cs coll r = some row) :
    (sc.find coll).isSome ∧ home sc (candidates sc cs) r = some coll ∧
      ∃ m ∈ gids sc (candidates sc cs), canon sc (candidates sc cs) m = r ∧
        Live sc (inputs sc (candidates sc cs)) m := by
  unfold view present presentWith at h
  split at h
  · cases h
  · rename_i c hc
    split at h
    · rename_i hcond
      obtain ⟨hh, m, hm, hcm, hl⟩ := hcond
      exact ⟨by simp [hc], hh, m, hm, hcm, hl⟩
    · cases h

theorem view_mem_gids {sc : Schema} {cs : List (Change Value)} {coll : String} {r : Gid}
    {row : Row} (h : view sc cs coll r = some row) : r ∈ gids sc (candidates sc cs) :=
  mem_gids_of_home sc _ (view_some h).2.1

theorem unmerged_iff (sc : Schema) (cs : List (Change Value)) (coll : String) (a b : Gid) :
    (coll, a, b) ∈ unmerged sc cs ↔
      a < b ∧ ∃ c ∈ sc.collections, c.name = coll ∧
        ∃ ra rb, view sc cs coll a = some ra ∧ view sc cs coll b = some rb ∧
          ∃ key ∈ c.identityKeys, ∀ f ∈ key,
            ∃ v, v ≠ .null ∧ fieldValue ra f = some v ∧ fieldValue rb f = some v := by
  have hs : ∀ (n : String), ((gids sc (candidates sc cs)).filterMap fun r =>
      (view sc cs n r).map (r, ·)).Pairwise (fun p q : Gid × Row => p.1 < q.1) := by
    intro n
    apply List.Pairwise.filterMap _ _ (sorted_gidSet _)
    intro x y hxy p hp q hq
    simp only [Option.map_eq_some_iff] at hp hq
    obtain ⟨_, _, rfl⟩ := hp
    obtain ⟨_, _, rfl⟩ := hq
    exact hxy
  have hm : ∀ (n : String) (p : Gid × Row), p ∈ ((gids sc (candidates sc cs)).filterMap fun r =>
      (view sc cs n r).map (r, ·)) ↔ view sc cs n p.1 = some p.2 := by
    intro n p
    simp only [List.mem_filterMap, Option.map_eq_some_iff]
    constructor
    · rintro ⟨r, _, row, hrow, rfl⟩; exact hrow
    · intro h; exact ⟨p.1, view_mem_gids h, p.2, h, rfl⟩
  have asym : ∀ p q : Gid × Row, p.1 < q.1 → ¬ q.1 < p.1 := fun _ _ h h' => Nat.lt_asymm h h'
  unfold unmerged unmergedIn
  simp only [List.mem_flatMap, List.mem_filterMap]
  constructor
  · rintro ⟨c, hc, ⟨p, q⟩, hpq, he⟩
    split at he
    · rename_i hany
      simp only [Option.some.injEq, Prod.mk.injEq] at he
      obtain ⟨rfl, rfl, rfl⟩ := he
      obtain ⟨hp, hq, hlt⟩ := (mem_pairsOf asym (hs _)).mp hpq
      obtain ⟨key, hk, hag⟩ := List.any_eq_true.mp hany
      exact ⟨hlt, c, hc, rfl, p.2, q.2, (hm _ _).mp hp, (hm _ _).mp hq, key, hk,
        (agreesOn_iff _ _ _).mp hag⟩
    · cases he
  · rintro ⟨hlt, c, hc, rfl, ra, rb, ha, hb, key, hk, hag⟩
    refine ⟨c, hc, ((a, ra), (b, rb)), (mem_pairsOf asym (hs _)).mpr
      ⟨(hm _ (a, ra)).mpr ha, (hm _ (b, rb)).mpr hb, hlt⟩, ?_⟩
    have : c.identityKeys.any (agreesOn ra rb) = true :=
      List.any_eq_true.mpr ⟨key, hk, (agreesOn_iff _ _ _).mpr hag⟩
    simp [this]

/-! ## Canonical gids -/

section Canon

variable (sc : Schema) (cs : List (Change Value))

theorem canon_eq_iff (a b : Gid) : canon sc cs a = canon sc cs b ↔ Grouped sc cs a b := by
  rw [canon_eq_runCanon, canon_eq_runCanon, runCanon, canonical_eq_iff, grouped_iff,
    groupedAt_iff]

theorem canon_le (g : Gid) : canon sc cs g ≤ g := by
  rw [canon_eq_runCanon]
  exact (canonical_spec _ g).2 g (.refl g)

theorem canon_canon (g : Gid) : canon sc cs (canon sc cs g) = canon sc cs g :=
  ((canon_eq_iff sc cs _ _).mpr (grouped_canon sc cs g)).symm

/-- A shown row's gid is its group's canonical gid. -/
theorem canon_of_view {coll : String} {r : Gid} {row : Row} (h : view sc cs coll r = some row) :
    canon sc (candidates sc cs) r = r := by
  obtain ⟨_, _, m, _, rfl, _⟩ := view_some h
  exact canon_canon sc _ m

theorem grouped_refl (g : Gid) : Grouped sc cs g g := (canon_eq_iff sc cs g g).mp rfl

theorem grouped_symm {g h : Gid} (hg : Grouped sc cs g h) : Grouped sc cs h g :=
  (canon_eq_iff sc cs h g).mp ((canon_eq_iff sc cs g h).mpr hg).symm

theorem grouped_trans {g h i : Gid} (h₁ : Grouped sc cs g h) (h₂ : Grouped sc cs h i) :
    Grouped sc cs g i :=
  (canon_eq_iff sc cs g i).mp
    (((canon_eq_iff sc cs g h).mpr h₁).trans ((canon_eq_iff sc cs h i).mpr h₂))

theorem joined_grouped {P : Gid → Gid → Prop} (hP : ∀ u v, P u v → Grouped sc cs u v) {u v : Gid}
    (h : Joined P u v) : Grouped sc cs u v := by
  induction h with
  | refl a => exact grouped_refl sc cs a
  | edge he => exact hP _ _ he
  | symm _ ih => exact grouped_symm sc cs ih
  | trans _ _ ih₁ ih₂ => exact grouped_trans sc cs ih₁ ih₂

/-- The groups are closed under keys that agree through them. -/
theorem grouped_of_keyPair {u v : Gid} (h : KeyPair sc cs (Grouped sc cs) u v) :
    Grouped sc cs u v := by
  have hR : ∀ g h, Grouped sc cs g h → groupedAt sc cs (gids sc cs).length g h :=
    fun g h => (grouped_iff sc cs g h).mp
  exact ⟨(gids sc cs).length + 1, .edge (.inr (keyPair_mono sc cs hR h))⟩

end Canon

/-! ## Recording a pair as one entity -/

theorem eq_of_isLE_isLE {α : Type} {cmp : α → α → Ordering} [OrientedCmp cmp] [LawfulEqCmp cmp]
    {a b : α} (h₁ : (cmp a b).isLE) (h₂ : (cmp b a).isLE) : a = b := by
  rw [OrientedCmp.eq_swap (cmp := cmp) (a := b)] at h₂
  cases hc : cmp a b <;> simp_all [Ordering.swap]
  all_goals exact LawfulEqCmp.eq_of_compare hc

section Record

/-! Here `D` is a list of candidate changes and `x` an alias written on a gid of a minted
collection that it already belongs to. -/

variable (sc : Schema) (D : List (Change Value)) (x : Change Value) {c : Collection}
  (hxc : sc.find x.collection = some c) (hmint : c.natural = none)
  (hhome : home sc D x.gid = some x.collection) (hfield : x.field = ALIAS)

include hhome in
theorem home_cons : home sc (x :: D) = home sc D := by
  funext g
  by_cases hg : x.gid = g
  · subst hg
    have hh := hhome
    unfold home at hh ⊢
    simp only [List.filter_cons, decide_true, ↓reduceIte, List.map_cons, List.foldl_cons]
    obtain ⟨m, hm, hm2⟩ := Option.map_eq_some_iff.mp hh
    have hold := fold_keep_spec (cmp := claimFirst) (key := id) _ none m hm
    obtain ⟨m', hm'⟩ := (keep_some (cmp := claimFirst) (key := id) none (x.clock, x.collection))
    rw [hm']
    cases hn : List.foldl (keep claimFirst id) (some m')
        (List.map (fun c => (c.clock, c.collection)) (List.filter (fun c => decide (c.gid = x.gid)) D)) with
    | none =>
      have := (fold_keep_none (cmp := claimFirst) (key := id) _ _).mp hn
      cases this.1
    | some n =>
      have hnew := fold_keep_spec (cmp := claimFirst) (key := id) _ _ n hn
      simp only [keep, Option.some.injEq] at hm'
      subst hm'
      rw [hm]
      simp only [Option.map_some, Option.some.injEq]
      rcases hnew.1 with hn' | hn'
      · cases hn'; exact hm2.symm
      · have hmL : m ∈ List.map (fun c => (c.clock, c.collection))
            (List.filter (fun c => decide (c.gid = x.gid)) D) := by
          rcases hold.1 with h | h
          · cases h
          · exact h
        exact congrArg Prod.snd
          (eq_of_isLE_isLE (cmp := claimFirst) (hold.2.1 n hn') (hnew.2.1 m hmL))
  · unfold home
    simp [hg]

include hhome in
theorem claimed_cons : claimed sc (x :: D) = x :: claimed sc D := by
  unfold claimed
  rw [home_cons sc D x hhome]
  simp [hhome]

include hhome in
theorem homeCollection_cons : homeCollection sc (x :: D) = homeCollection sc D := by
  funext g; simp only [homeCollection, home_cons sc D x hhome]

include hhome in
theorem gids_cons : gids sc (x :: D) = gids sc D := by
  have hx : x.gid ∈ gids sc D := mem_gids_of_home sc D hhome
  unfold gids at hx ⊢
  rw [mem_gidSet] at hx
  apply gidSet_eq_of_mem_iff
  intro g
  rw [claimed_cons sc D x hhome]
  simp only [List.map_cons, List.mem_cons]
  constructor
  · rintro (rfl | h)
    · exact hx
    · exact h
  · exact .inr

include hhome in
theorem keyWrites_cons {g : Gid} (hg : g ≠ x.gid) (f : String) :
    keyWrites sc (x :: D) g f = keyWrites sc D g f := by
  unfold keyWrites
  rw [claimed_cons sc D x hhome]
  simp [Ne.symm hg]

include hxc hmint hhome in
theorem homeCollection_x : homeCollection sc D x.gid = some c := by
  simp [homeCollection, hhome, hxc]

include hxc hmint hhome in
theorem ne_of_natural {g : Gid} {c' : Collection} {fields : List String}
    (hc : homeCollection sc D g = some c') (hn : c'.natural = some fields) : g ≠ x.gid := by
  rintro rfl
  rw [homeCollection_x sc D x hxc hmint hhome] at hc
  cases hc
  rw [hmint] at hn
  cases hn

include hxc hmint hhome in
theorem key_cons : key sc (x :: D) = key sc D := by
  funext g
  cases hc : homeCollection sc D g with
  | none => simp [key, homeCollection_cons sc D x hhome, hc]
  | some c' =>
    cases hn : c'.natural with
    | none => simp [key, homeCollection_cons sc D x hhome, hc, hn]
    | some fields =>
      have hg := ne_of_natural sc D x hxc hmint hhome hc hn
      have hD : Derives sc (x :: D) g = Derives sc D g := by
        funext c₀ fs k
        simp only [Derives, keyWrites_cons sc D x hhome hg]
      unfold key FirstKey
      rw [homeCollection_cons sc D x hhome, hD]

include hxc hmint hhome in
theorem unverified_cons : Unverified sc (x :: D) = Unverified sc D := by
  funext g
  simp only [Unverified, homeCollection_cons sc D x hhome, key_cons sc D x hxc hmint hhome]

include hxc hmint hhome in
theorem keyFieldOk_cons : keyFieldOk sc (x :: D) = keyFieldOk sc D := by
  funext y
  unfold keyFieldOk
  rw [homeCollection_cons sc D x hhome, key_cons sc D x hxc hmint hhome]
  cases hc : homeCollection sc D y.gid with
  | none => rfl
  | some c' =>
    cases hn : c'.natural with
    | none => simp only [hn]
    | some fields =>
      have hg := ne_of_natural sc D x hxc hmint hhome hc hn
      simp only [hn, Counts, keyWrites_cons sc D x hhome hg]

include hxc hmint hhome in
theorem accepted_cons : accepted sc (x :: D) = x :: accepted sc D := by
  unfold accepted
  rw [claimed_cons sc D x hhome, keyFieldOk_cons sc D x hxc hmint hhome]
  have : keyFieldOk sc D x := by
    simp [keyFieldOk, homeCollection_x sc D x hxc hmint hhome, hmint]
  simp [this]

include hxc hmint hhome hfield in
theorem registers_cons : registers sc (x :: D) = registers sc D := by
  unfold registers
  rw [accepted_cons sc D x hxc hmint hhome]
  simp [hfield]

include hxc hmint hhome hfield in
theorem keyPair_cons : KeyPair sc (x :: D) = KeyPair sc D := by
  funext R a b
  simp only [KeyPair, homeCollection_cons sc D x hhome, home_cons sc D x hhome,
    unverified_cons sc D x hxc hmint hhome, registers_cons sc D x hxc hmint hhome hfield]

include hxc hmint hhome hfield in
theorem groupedAt_cons (k : Nat) {a b : Gid} (h : groupedAt sc D k a b) :
    groupedAt sc (x :: D) k a b := by
  have he : ∀ e, e ∈ edges sc D → e ∈ edges sc (x :: D) := by
    intro e he
    obtain ⟨y, hy, hye⟩ := List.mem_filterMap.mp he
    refine List.mem_filterMap.mpr ⟨y, ?_, ?_⟩
    · rw [accepted_cons sc D x hxc hmint hhome]; exact .tail _ hy
    · rw [home_cons sc D x hhome, unverified_cons sc D x hxc hmint hhome]; exact hye
  induction k generalizing a b with
  | zero => exact Joined.mono (fun a b h => he _ h) h
  | succ k ih =>
    refine Joined.mono (fun a b h => ?_) h
    rcases h with h | h
    · exact .inl (he _ h)
    · rw [keyPair_cons sc D x hxc hmint hhome hfield]
      exact .inr (keyPair_mono sc D (fun _ _ => ih) h)

include hxc hmint hhome hfield in
theorem grouped_cons {a b : Gid} (h : Grouped sc D a b) : Grouped sc (x :: D) a b := by
  obtain ⟨k, hk⟩ := h
  exact ⟨k, groupedAt_cons sc D x hxc hmint hhome hfield k hk⟩

include hxc hmint hhome hfield in
/-- The alias joins its two ends when its target belongs to the same collection. -/
theorem grouped_cons_edge {t : Gid} (hv : x.value = .ref t) (ht : home sc D t = some x.collection) :
    Grouped sc (x :: D) x.gid t := by
  have hverified : ∀ g, home sc D g = some x.collection → ¬ Unverified sc D g := by
    rintro g hg ⟨c', fields, hc', hn, _⟩
    simp only [homeCollection, hg, Option.bind_some, hxc, Option.some.injEq] at hc'
    subst hc'
    rw [hmint] at hn
    cases hn
  refine ⟨0, .edge ?_⟩
  refine List.mem_filterMap.mpr ⟨x, ?_, ?_⟩
  · rw [accepted_cons sc D x hxc hmint hhome]; exact .head _
  · rw [home_cons sc D x hhome, unverified_cons sc D x hxc hmint hhome]
    simp [hfield, hv, ht, hverified _ hhome, hverified _ ht]

include hxc hmint hhome in
theorem mem_edges_cons {e : Edge} (he : e ∈ edges sc (x :: D)) :
    e ∈ edges sc D ∨ ∃ t, x.value = .ref t ∧ e = (x.gid, t) := by
  unfold edges at he
  rw [accepted_cons sc D x hxc hmint hhome, home_cons sc D x hhome,
    unverified_cons sc D x hxc hmint hhome, List.filterMap_cons] at he
  split at he
  · exact .inl (by unfold edges; exact he)
  · rename_i e' hfe
    rcases List.mem_cons.mp he with rfl | he
    · right
      split at hfe
      · split at hfe
        · rename_i t _
          split at hfe
          · cases hfe; exact ⟨t, by assumption, rfl⟩
          · cases hfe
        · cases hfe
      · cases hfe
    · exact .inl (by unfold edges; exact he)

include hxc hmint hhome hfield in
/-- An alias whose ends are already one group adds no grouping. -/
theorem grouped_of_cons (hedge : ∀ t, x.value = .ref t → Grouped sc D x.gid t) (k : Nat)
    {u v : Gid} (h : groupedAt sc (x :: D) k u v) : Grouped sc D u v := by
  have he : ∀ u v, (u, v) ∈ edges sc (x :: D) → Grouped sc D u v := by
    intro u v huv
    rcases mem_edges_cons sc D x hxc hmint hhome huv with h | ⟨t, hv, he⟩
    · exact ⟨0, .edge h⟩
    · simp only [Prod.mk.injEq] at he
      obtain ⟨h1, h2⟩ := he
      subst h1 h2
      exact hedge _ hv
  induction k generalizing u v with
  | zero => exact joined_grouped sc D he h
  | succ k ih =>
    refine joined_grouped sc D (fun u v huv => ?_) h
    rcases huv with huv | huv
    · exact he u v huv
    · rw [keyPair_cons sc D x hxc hmint hhome hfield] at huv
      exact grouped_of_keyPair sc D (keyPair_mono sc D (fun _ _ => ih) huv)

include hxc hmint hhome hfield in
theorem inputs_cons :
    inputs sc (x :: D) = ⟨registers sc D, home sc D, gids sc D, canon sc (x :: D), Unverified sc D⟩ := by
  simp only [inputs, registers_cons sc D x hxc hmint hhome hfield, home_cons sc D x hhome,
    gids_cons sc D x hhome, unverified_cons sc D x hxc hmint hhome]

include hxc hmint hhome hfield in
/-- Of a gid of the alias's collection, the record joins its group with nothing but the group
of the other end: `a` and `b` being the ends. -/
theorem grouped_cons_within {a b : Gid}
    (hab : ∀ t, x.value = .ref t → (x.gid = a ∧ t = b) ∨ (x.gid = b ∧ t = a))
    (ha : home sc D a = some x.collection) (hb : home sc D b = some x.collection)
    (k : Nat) {u v : Gid} (h : groupedAt sc (x :: D) k u v) (hu : home sc D u = some x.collection) :
    Grouped sc D u v ∨
      ((Grouped sc D u a ∨ Grouped sc D u b) ∧ (Grouped sc D v a ∨ Grouped sc D v b)) := by
  let J : Gid → Gid → Prop := fun u v => Grouped sc D u v ∨
      ((Grouped sc D u a ∨ Grouped sc D u b) ∧ (Grouped sc D v a ∨ Grouped sc D v b))
  let Q : Gid → Gid → Prop := fun u v =>
    (home sc D u = some x.collection ↔ home sc D v = some x.collection) ∧
      (home sc D u = some x.collection → J u v)
  have Jsymm : ∀ u v, J u v → J v u := by
    rintro u v (h | ⟨h1, h2⟩)
    · exact .inl (grouped_symm sc D h)
    · exact .inr ⟨h2, h1⟩
  have Jtrans : ∀ u v w, J u v → J v w → J u w := by
    rintro u v w (h | ⟨h1, h2⟩) (h' | ⟨h1', h2'⟩)
    · exact .inl (grouped_trans sc D h h')
    · exact .inr ⟨h1'.imp (grouped_trans sc D h) (grouped_trans sc D h), h2'⟩
    · exact .inr ⟨h1, h2.imp (grouped_trans sc D (grouped_symm sc D h'))
        (grouped_trans sc D (grouped_symm sc D h'))⟩
    · exact .inr ⟨h1, h2'⟩
  have hQ : ∀ {P : Gid → Gid → Prop}, (∀ u v, P u v → Q u v) → ∀ {u v}, Joined P u v → Q u v := by
    intro P hP u v hj
    induction hj with
    | refl a => exact ⟨Iff.rfl, fun _ => .inl (grouped_refl sc D a)⟩
    | edge he => exact hP _ _ he
    | symm _ ih => exact ⟨ih.1.symm, fun h => Jsymm _ _ (ih.2 (ih.1.mpr h))⟩
    | trans _ _ ih₁ ih₂ =>
      exact ⟨ih₁.1.trans ih₂.1, fun h => Jtrans _ _ _ (ih₁.2 h) (ih₂.2 (ih₁.1.mp h))⟩
  have hedge : ∀ u v, (u, v) ∈ edges sc (x :: D) → Q u v := by
    intro u v huv
    rcases mem_edges_cons sc D x hxc hmint hhome huv with h | ⟨t, hv, he⟩
    · have := home_eq_of_edge sc D h
      exact ⟨by rw [this], fun _ => .inl ⟨0, .edge h⟩⟩
    · simp only [Prod.mk.injEq] at he
      obtain ⟨h1, h2⟩ := he
      subst h1 h2
      rcases hab _ hv with ⟨e1, e2⟩ | ⟨e1, e2⟩ <;> rw [e1, e2]
      · exact ⟨by rw [ha, hb], fun _ => .inr ⟨.inl (grouped_refl sc D a), .inr (grouped_refl sc D b)⟩⟩
      · exact ⟨by rw [ha, hb], fun _ => .inr ⟨.inr (grouped_refl sc D b), .inl (grouped_refl sc D a)⟩⟩
  have hkey : ∀ R u v, KeyPair sc (x :: D) R u v → Q u v := by
    intro R u v hk
    rw [keyPair_cons sc D x hxc hmint hhome hfield] at hk
    obtain ⟨c', fields, hc', hn', hvu, -⟩ := hk
    have hne : home sc D u ≠ some x.collection := by
      intro hu
      simp only [homeCollection, hu, Option.bind_some, hxc, Option.some.injEq] at hc'
      subst hc'; rw [hmint] at hn'; cases hn'
    exact ⟨by rw [hvu], fun h => absurd h hne⟩
  cases k with
  | zero => exact (hQ hedge h).2 hu
  | succ k =>
    exact (hQ (fun u v huv => huv.elim (hedge u v) (hkey _ u v)) h).2 hu

end Record

/-- Joining groups, the registers, gids and verification unchanged, keeps every live member
live. -/
theorem liveAt_mono_canon (sc : Schema) (r : State Value) (h : Gid → Option String) (gs : List Gid)
    (u : Gid → Prop) {c₁ c₂ : Gid → Gid} (hc : ∀ m o, c₁ m = c₁ o → c₂ m = c₂ o) (k : Nat) :
    ∀ g, liveAt sc ⟨r, h, gs, c₁, u⟩ k g → liveAt sc ⟨r, h, gs, c₂, u⟩ k g := by
  induction k with
  | zero => intro g hg; exact hg
  | succ k ih =>
    rintro g (hg | ⟨hg, hu, hd, c, hcf, hall⟩)
    · exact .inl (ih g hg)
    · refine .inr ⟨hg, hu, hd, c, hcf, fun f hf t ht => ?_⟩
      have := hall f hf t ht
      have hreg : register ⟨r, h, gs, c₂, u⟩ g f.name = register ⟨r, h, gs, c₁, u⟩ g f.name := rfl
      rw [hreg]
      generalize register ⟨r, h, gs, c₁, u⟩ g f.name = e at this ⊢
      rcases e with _ | ⟨v, k'⟩
      · trivial
      · cases v <;> simp only [ownerAllows] at this ⊢
        obtain ⟨hh, m, hm, hcm, hl⟩ := this
        exact ⟨hh, m, hm, hc _ _ hcm, ih m hl⟩

theorem find?_of_mem {l : List Collection} (hnd : (l.map (·.name)).Nodup) {c : Collection}
    (hc : c ∈ l) : l.find? (·.name = c.name) = some c := by
  induction l with
  | nil => cases hc
  | cons d ds ih =>
    simp only [List.map_cons, List.nodup_cons, List.mem_map] at hnd
    rcases List.mem_cons.mp hc with rfl | hc
    · simp
    · have hne : d.name ≠ c.name := fun h => hnd.1 ⟨c, hc, h.symm⟩
      simp [hne, ih hnd.2 hc]

theorem find_of_mem {sc : Schema} (hnd : (sc.collections.map (·.name)).Nodup) {c : Collection}
    (hc : c ∈ sc.collections) : sc.find c.name = some c :=
  find?_of_mem hnd hc

/-- What a reported pair gives: a declared minted collection, whose name names it, and two shown
rows of it, the smaller gid first. -/
theorem unmerged_spec {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {coll : String} {a b : Gid} (h : (coll, a, b) ∈ unmerged sc cs) :
    ∃ c, sc.find coll = some c ∧ c.natural = none ∧ a < b ∧
      home sc (candidates sc cs) a = some coll ∧ home sc (candidates sc cs) b = some coll ∧
      canon sc (candidates sc cs) a = a ∧ canon sc (candidates sc cs) b = b := by
  obtain ⟨hlt, c, hc, rfl, ra, rb, ha, hb, key, hk, _⟩ := (unmerged_iff sc cs coll a b).mp h
  have hfind := find_of_mem restricted.1 hc
  obtain ⟨_, _, _, _, _, _, _, _, hid⟩ := restricted.2 c hc
  simp only [Collection.identityKeysDeclared, Bool.and_eq_true, Bool.or_eq_true,
    Option.isNone_iff_eq_none, List.isEmpty_iff] at hid
  have hn : c.natural = none := by
    rcases hid.1 with h | h
    · exact h
    · rw [h] at hk; cases hk
  exact ⟨c, hfind, hn, hlt, (view_some ha).2.1, (view_some hb).2.1, canon_of_view sc cs ha,
    canon_of_view sc cs hb⟩

/-- A record of a reported pair is a candidate, so the candidates gain exactly it. -/
theorem candidates_record {sc : Schema} {cs : List (Change Value)} {coll : String} {a b : Gid}
    {c : Collection} (hfind : sc.find coll = some c) (hne : a ≠ b) {x : Change Value}
    (hx : Records coll a b x) : candidates sc (x :: cs) = x :: candidates sc cs := by
  obtain ⟨hcoll, hfield, henc, hdir⟩ := hx
  have hok : (decide x.clock.encodable && aliasOk x && deletedOk x &&
      (sc.find x.collection).isSome) = true := by
    have hd : x.field ≠ DELETED := by rw [hfield]; decide
    have ha : aliasOk x = true := by
      unfold aliasOk
      rcases hdir with ⟨hg, hv⟩ | ⟨hg, hv⟩ <;> simp [hfield, hv, hg, hne, Ne.symm hne]
    simp [henc, ha, deletedOk, hd, hcoll, hfind]
  simp only [candidates, List.filter_cons, hok, ↓reduceIte]

/-- The facts the record lemmas need, from a record of a reported pair. -/
theorem record_setup {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {coll : String} {a b : Gid} (h : (coll, a, b) ∈ unmerged sc cs) {x : Change Value}
    (hx : Records coll a b x) :
    ∃ c, sc.find x.collection = some c ∧ c.natural = none ∧
      home sc (candidates sc cs) x.gid = some x.collection ∧ x.field = ALIAS ∧
      candidates sc (x :: cs) = x :: candidates sc cs ∧ a < b ∧
      Grouped sc (candidates sc (x :: cs)) a b ∧
      canon sc (candidates sc cs) a = a ∧ canon sc (candidates sc cs) b = b ∧
      home sc (candidates sc cs) b = some coll := by
  obtain ⟨c, hfind, hn, hlt, ha, hb, hca, hcb⟩ := unmerged_spec restricted h
  have hcand := candidates_record (cs := cs) hfind (Nat.ne_of_lt hlt) hx
  obtain ⟨hcoll, hfield, _, hdir⟩ := hx
  subst hcoll
  have hhome : home sc (candidates sc cs) x.gid = some x.collection := by
    rcases hdir with ⟨hg, _⟩ | ⟨hg, _⟩ <;> rw [hg] <;> assumption
  refine ⟨c, hfind, hn, hhome, hfield, hcand, hlt, ?_, hca, hcb, hb⟩
  rw [hcand]
  rcases hdir with ⟨hg, hv⟩ | ⟨hg, hv⟩
  · have := grouped_cons_edge sc _ x hfind hn hhome hfield hv ha
    rw [hg] at this
    exact (canon_eq_iff sc _ _ _).mp ((canon_eq_iff sc _ _ _).mpr this).symm
  · have := grouped_cons_edge sc _ x hfind hn hhome hfield hv hb
    rw [hg] at this
    exact this

/-- After a record of a reported pair, the smaller gid is still shown. -/
theorem record_keeps_row {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {coll : String} {a b : Gid} (h : (coll, a, b) ∈ unmerged sc cs) {x : Change Value}
    (hx : Records coll a b x) : view sc (x :: cs) coll a ≠ none := by
  obtain ⟨c, hfind, hn, hhome, hfield, hcand, hlt, hg, hca, hcb, hb⟩ := record_setup restricted h hx
  obtain ⟨-, -, -, -, ha, -⟩ := unmerged_spec restricted h
  obtain ⟨-, -, -, -, ra, -, hva, -⟩ := (unmerged_iff sc cs coll a b).mp h
  have hcoll : x.collection = coll := hx.1
  have ha' : home sc (candidates sc cs) a = some x.collection := by rw [hcoll]; exact ha
  have hb' : home sc (candidates sc cs) b = some x.collection := by rw [hcoll]; exact hb
  have hab : ∀ t, x.value = .ref t → (x.gid = a ∧ t = b) ∨ (x.gid = b ∧ t = a) := by
    intro t ht
    rcases hx.2.2.2 with ⟨hg', hv⟩ | ⟨hg', hv⟩ <;> rw [hv] at ht <;> cases ht
    · exact .inr ⟨hg', rfl⟩
    · exact .inl ⟨hg', rfl⟩
  have hgr : ∀ g h, Grouped sc (candidates sc cs) g h → Grouped sc (x :: candidates sc cs) g h :=
    fun g h => grouped_cons sc _ x hfind hn hhome hfield
  have hca' : canon sc (x :: candidates sc cs) a = a := by
    obtain ⟨k, hk⟩ := grouped_canon sc (x :: candidates sc cs) a
    have hle := canon_le sc (x :: candidates sc cs) a
    have hr := grouped_cons_within sc _ x hfind hn hhome hfield hab ha' hb' k hk ha'
    have hlo : a ≤ canon sc (x :: candidates sc cs) a := by
      have hcr := canon_le sc (candidates sc cs) (canon sc (x :: candidates sc cs) a)
      rcases hr with hr | ⟨_, hr | hr⟩
      · have := (canon_eq_iff sc _ _ _).mpr hr
        dsimp only [Gid] at *; omega
      · have := (canon_eq_iff sc _ _ _).mpr hr
        dsimp only [Gid] at *; omega
      · have := (canon_eq_iff sc _ _ _).mpr hr
        dsimp only [Gid] at *; omega
    dsimp only [Gid] at *; omega
  have hfind' : sc.find coll = some c := by rw [← hcoll]; exact hfind
  obtain ⟨-, -, m, hm, hcm, hlive⟩ := view_some hva
  unfold view present presentWith
  rw [hfind']
  · rw [hcand, inputs_cons sc _ x hfind hn hhome hfield]
    have hcm' : canon sc (x :: candidates sc cs) m = a := by
      rw [← hca']
      exact (canon_eq_iff sc _ _ _).mpr (hgr _ _ ((canon_eq_iff sc _ _ _).mp (hcm.trans hca.symm)))
    have hlive' : Live sc ⟨registers sc (candidates sc cs), home sc (candidates sc cs),
        gids sc (candidates sc cs), canon sc (x :: candidates sc cs),
        Unverified sc (candidates sc cs)⟩ m := by
      obtain ⟨k, hk⟩ := hlive
      exact ⟨k, liveAt_mono_canon sc _ _ _ _ (fun m o e => (canon_eq_iff sc _ _ _).mpr
        (hgr _ _ ((canon_eq_iff sc _ _ _).mp e))) k m hk⟩
    simp only
    split
    · simp
    · rename_i hno
      exact absurd ⟨ha, m, hm, hcm', hlive'⟩ hno

/-- **Recording a reported pair joins it**: once the alias arrives the two gids share a canonical
gid, the view shows no row at the larger, and still shows one at the smaller. -/
theorem record_joins {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {coll : String} {a b : Gid} (h : (coll, a, b) ∈ unmerged sc cs) {x : Change Value}
    (hx : Records coll a b x) :
    canon sc (candidates sc (x :: cs)) a = canon sc (candidates sc (x :: cs)) b ∧
      view sc (x :: cs) coll b = none ∧ view sc (x :: cs) coll a ≠ none := by
  obtain ⟨_, _, _, _, _, _, hlt, hg, _, _, _⟩ := record_setup restricted h hx
  have heq := (canon_eq_iff sc _ a b).mpr hg
  refine ⟨heq, ?_, record_keeps_row restricted h hx⟩
  cases hv : view sc (x :: cs) coll b with
  | none => rfl
  | some row =>
    have := canon_of_view sc _ hv
    have hle := canon_le sc (candidates sc (x :: cs)) a
    dsimp only [Gid] at *
    omega

/-- Recording a reported pair separates no group. -/
theorem record_keeps_groups {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {x : Change Value} (hx : RecordsUnmerged sc cs x) {g h : Gid}
    (hg : canon sc (candidates sc cs) g = canon sc (candidates sc cs) h) :
    canon sc (candidates sc (x :: cs)) g = canon sc (candidates sc (x :: cs)) h := by
  obtain ⟨coll, a, b, hm, hr⟩ := hx
  obtain ⟨c, hfind, hn, hhome, hfield, hcand, -⟩ := record_setup restricted hm hr
  rw [hcand]
  exact (canon_eq_iff sc _ _ _).mpr
    (grouped_cons sc _ x hfind hn hhome hfield ((canon_eq_iff sc _ _ _).mp hg))

/-- **Recording a reported pair leaves one group fewer**, or fewer still. -/
theorem record_shrinks {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {x : Change Value} (hx : RecordsUnmerged sc cs x) :
    groupCount sc (x :: cs) < groupCount sc cs := by
  obtain ⟨coll, a, b, hm, hr⟩ := hx
  obtain ⟨c, hfind, hn, hhome, hfield, hcand, hlt, hg, _, hcb, hb⟩ := record_setup restricted hm hr
  have hgr : ∀ g h, Grouped sc (candidates sc cs) g h → Grouped sc (candidates sc (x :: cs)) g h := by
    intro g h hgh; rw [hcand]; exact grouped_cons sc _ x hfind hn hhome hfield hgh
  unfold groupCount
  rw [hcand, gids_cons sc _ x hhome, ← hcand]
  apply length_filter_lt
  · intro g _ hp
    simp only [decide_eq_true_eq] at hp ⊢
    have h₁ := canon_le sc (candidates sc cs) g
    have h₂ := (canon_eq_iff sc _ _ _).mpr (hgr _ _ (grouped_canon sc (candidates sc cs) g))
    have h₃ := canon_le sc (candidates sc (x :: cs)) (canon sc (candidates sc cs) g)
    dsimp only [Gid] at *
    omega
  · refine ⟨b, mem_gids_of_home sc _ hb, by simp [hcb], ?_⟩
    simp only [decide_eq_true_eq]
    intro hb'
    have heq := (canon_eq_iff sc _ a b).mpr hg
    have hle := canon_le sc (candidates sc (x :: cs)) a
    dsimp only [Gid] at *
    omega

/-- **Records made one after another end**: at most as many as there are groups at the start. -/
theorem records_end {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted) :
    ∀ {xs : List (Change Value)}, RecordedFrom sc cs xs →
      xs.length + groupCount sc (xs ++ cs) ≤ groupCount sc cs
  | [], _ => by simp
  | x :: xs, ⟨hxs, hx⟩ => by
    have := records_end restricted hxs
    have := record_shrinks restricted hx
    simp only [List.length_cons, List.cons_append]
    omega

theorem groupCount_le (sc : Schema) (cs : List (Change Value)) :
    groupCount sc cs ≤ (gids sc (candidates sc cs)).length :=
  List.length_filter_le _ _

/-- Every reported pair can be recorded, so records stop only when none is reported. -/
theorem unmerged_nil_of_no_record (sc : Schema) (cs : List (Change Value))
    (none_left : ∀ x, ¬ RecordsUnmerged sc cs x) : unmerged sc cs = [] := by
  cases hu : unmerged sc cs with
  | nil => rfl
  | cons p ps =>
    obtain ⟨coll, a, b⟩ := p
    exfalso
    apply none_left ⟨coll, b, ALIAS, .ref a, ⟨0, 0, 0⟩⟩
    refine ⟨coll, a, b, by rw [hu]; exact .head _, rfl, rfl, ?_, .inl ⟨rfl, rfl⟩⟩
    simp [Hlc.encodable]

theorem joined_of_joined {P Q : Gid → Gid → Prop} (h : ∀ a b, P a b → Joined Q a b) {a b : Gid}
    (hj : Joined P a b) : Joined Q a b := by
  induction hj with
  | refl a => exact .refl a
  | edge he => exact h _ _ he
  | symm _ ih => exact .symm ih
  | trans _ _ ih₁ ih₂ => exact .trans ih₁ ih₂

/-- Of two records of one reported pair, whatever their directions and clocks, the groups one
gives are among those the other gives. -/
theorem groupedAt_records {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {coll : String} {a b : Gid} (h : (coll, a, b) ∈ unmerged sc cs) {x y : Change Value}
    (hx : Records coll a b x) (hy : Records coll a b y) (k : Nat) {g g' : Gid}
    (hg : groupedAt sc (x :: candidates sc cs) k g g') :
    groupedAt sc (y :: candidates sc cs) k g g' := by
  obtain ⟨c, hfind, hn, hhx, hfx, -, -, -, -, -, hb⟩ := record_setup restricted h hx
  obtain ⟨c', hfind', hn', hhy, hfy, -, -, -, -, -, -⟩ := record_setup restricted h hy
  obtain ⟨hcx, -, -, hdx⟩ := hx
  obtain ⟨hcy, -, -, hdy⟩ := hy
  have ha : home sc (candidates sc cs) a = some coll := by
    obtain ⟨_, _, _, _, ha, _⟩ := unmerged_spec restricted h; exact ha
  have hv' : ∀ g, home sc (candidates sc cs) g = some y.collection →
      ¬ Unverified sc (candidates sc cs) g := by
    rintro g hg' ⟨c₀, fields, hc₀, hn₀, _⟩
    simp only [homeCollection, hg', Option.bind_some, hfind', Option.some.injEq] at hc₀
    subst hc₀; rw [hn'] at hn₀; cases hn₀
  have ha' : home sc (candidates sc cs) a = some y.collection := hcy ▸ ha
  have hb' : home sc (candidates sc cs) b = some y.collection := hcy ▸ hb
  have hyedge : (y.gid, if y.gid = a then b else a) ∈ edges sc (y :: candidates sc cs) := by
    refine List.mem_filterMap.mpr ⟨y, ?_, ?_⟩
    · rw [accepted_cons sc _ y hfind' hn' hhy]; exact .head _
    · rw [home_cons sc _ y hhy, unverified_cons sc _ y hfind' hn' hhy]
      have hne : a ≠ b := by
        obtain ⟨_, _, _, hlt, _⟩ := unmerged_spec restricted h; exact Nat.ne_of_lt hlt
      rcases hdy with ⟨hg, hv⟩ | ⟨hg, hv⟩
      · simp [hfy, hv, hg, Ne.symm hne, ha', hv' _ ha', hv' _ hb']
      · simp [hfy, hv, hg, hb', hv' _ ha', hv' _ hb']
  have hy₀ : Joined (fun u v => (u, v) ∈ edges sc (y :: candidates sc cs)) a b := by
    have hne : a ≠ b := by
      obtain ⟨_, _, _, hlt, _⟩ := unmerged_spec restricted h; exact Nat.ne_of_lt hlt
    rcases hdy with ⟨hg, _⟩ | ⟨hg, _⟩
    · rw [hg] at hyedge; simp only [Ne.symm hne, ↓reduceIte] at hyedge
      exact .symm (.edge hyedge)
    · rw [hg] at hyedge; simp only [↓reduceIte] at hyedge
      exact .edge hyedge
  have hedge : ∀ u v, (u, v) ∈ edges sc (x :: candidates sc cs) →
      Joined (fun u v => (u, v) ∈ edges sc (y :: candidates sc cs)) u v := by
    intro u v he
    rcases mem_edges_cons sc _ x hfind hn hhx he with he | ⟨t, hv, he⟩
    · refine .edge (List.mem_filterMap.mpr ?_)
      obtain ⟨z, hz, hze⟩ := List.mem_filterMap.mp he
      refine ⟨z, ?_, ?_⟩
      · rw [accepted_cons sc _ y hfind' hn' hhy]; exact .tail _ hz
      · rw [home_cons sc _ y hhy, unverified_cons sc _ y hfind' hn' hhy]; exact hze
    · simp only [Prod.mk.injEq] at he
      obtain ⟨rfl, rfl⟩ := he
      rcases hdx with ⟨hg, hv'⟩ | ⟨hg, hv'⟩ <;> rw [hv'] at hv <;> cases hv <;> rw [hg]
      · exact .symm hy₀
      · exact hy₀
  induction k generalizing g g' with
  | zero => exact joined_of_joined hedge hg
  | succ k ih =>
    refine joined_of_joined (fun u v huv => ?_) hg
    rcases huv with he | hk
    · exact Joined.mono (fun _ _ h => .inl h) (hedge u v he)
    · refine .edge (.inr ?_)
      rw [keyPair_cons sc _ y hfind' hn' hhy hfy]
      rw [keyPair_cons sc _ x hfind hn hhx hfx] at hk
      exact keyPair_mono sc _ (fun _ _ => ih) hk

/-- **The view after recording a reported pair does not depend on how it is recorded**: from
either gid to the other, at any clock. -/
theorem record_any_way {sc : Schema} {cs : List (Change Value)} (restricted : sc.Restricted)
    {coll : String} {a b : Gid} (h : (coll, a, b) ∈ unmerged sc cs) {x y : Change Value}
    (hx : Records coll a b x) (hy : Records coll a b y) :
    view sc (x :: cs) = view sc (y :: cs) ∧
      canon sc (candidates sc (x :: cs)) = canon sc (candidates sc (y :: cs)) := by
  obtain ⟨c, hfind, hn, hhx, hfx, hcx, -⟩ := record_setup restricted h hx
  obtain ⟨c', hfind', hn', hhy, hfy, hcy, -⟩ := record_setup restricted h hy
  have hG : Grouped sc (x :: candidates sc cs) = Grouped sc (y :: candidates sc cs) := by
    funext g g'
    apply propext
    constructor
    · rintro ⟨k, hk⟩; exact ⟨k, groupedAt_records restricted h hx hy k hk⟩
    · rintro ⟨k, hk⟩; exact ⟨k, groupedAt_records restricted h hy hx k hk⟩
  have hcanon : canon sc (x :: candidates sc cs) = canon sc (y :: candidates sc cs) := by
    funext g; unfold canon; rw [hG]
  refine ⟨?_, by rw [hcx, hcy]; exact hcanon⟩
  unfold view
  rw [hcx, hcy]
  simp only [inputs, registers_cons sc _ x hfind hn hhx hfx, registers_cons sc _ y hfind' hn' hhy hfy,
    home_cons sc _ x hhx, home_cons sc _ y hhy, gids_cons sc _ x hhx, gids_cons sc _ y hhy,
    unverified_cons sc _ x hfind hn hhx, unverified_cons sc _ y hfind' hn' hhy, hcanon]


/-! ## Any alias between gids of one minted collection -/

/-- `x` is an alias between two gids that already belong, among the changes `cs`, to one minted
collection: what any device records when it finds two rows to be one entity, from whatever view,
at whatever clock, and however often. -/
def AliasWithin (sc : Schema) (cs : List (Change Value)) (x : Change Value) : Prop :=
  ∃ c t, sc.find x.collection = some c ∧ c.natural = none ∧ x.field = ALIAS ∧ x.value = .ref t ∧
    home sc (candidates sc cs) x.gid = some x.collection ∧
    home sc (candidates sc cs) t = some x.collection

open Classical in
/-- How many of `xs`, latest first, changed the view when they arrived after `cs` and those
before them. -/
noncomputable def viewChanges (sc : Schema) (cs : List (Change Value)) : List (Change Value) → Nat
  | [] => 0
  | x :: xs => viewChanges sc cs xs + if view sc (x :: (xs ++ cs)) = view sc (xs ++ cs) then 0 else 1

theorem candidates_cons (sc : Schema) (x : Change Value) (cs : List (Change Value)) :
    candidates sc (x :: cs) = candidates sc cs ∨ candidates sc (x :: cs) = x :: candidates sc cs := by
  unfold candidates
  rw [List.filter_cons]
  split
  · exact .inr rfl
  · exact .inl rfl

/-- Fewer or as many groups when the gids are the same and no group splits; fewer when some gid
canonical before is not after. -/
theorem count_le {sc : Schema} {D D' : List (Change Value)} (hgids : gids sc D' = gids sc D)
    (hgr : ∀ g h, Grouped sc D g h → Grouped sc D' g h) :
    ((gids sc D').filter fun g => decide (canon sc D' g = g)).length ≤
      ((gids sc D).filter fun g => decide (canon sc D g = g)).length ∧
    ((∃ r ∈ gids sc D, canon sc D r = r ∧ canon sc D' r ≠ r) →
      ((gids sc D').filter fun g => decide (canon sc D' g = g)).length <
        ((gids sc D).filter fun g => decide (canon sc D g = g)).length) := by
  have hpq : ∀ g ∈ gids sc D, decide (canon sc D' g = g) = true → decide (canon sc D g = g) = true := by
    intro g _ hp
    simp only [decide_eq_true_eq] at hp ⊢
    have h₁ := canon_le sc D g
    have h₂ := (canon_eq_iff sc _ _ _).mpr (hgr _ _ (grouped_canon sc D g))
    have h₃ := canon_le sc D' (canon sc D g)
    dsimp only [Gid] at *
    omega
  rw [hgids]
  refine ⟨length_filter_mono hpq, fun ⟨r, hr, h₁, h₂⟩ => length_filter_lt hpq ⟨r, hr, ?_, ?_⟩⟩
  · simpa using h₁
  · simpa using h₂

section Within

variable {sc : Schema} {cs : List (Change Value)} {x : Change Value}

theorem within_home (hx : AliasWithin sc cs x) :
    home sc (candidates sc (x :: cs)) = home sc (candidates sc cs) := by
  obtain ⟨c, t, hxc, hmint, hfield, hv, hhome, ht⟩ := hx
  rcases candidates_cons sc x cs with h | h <;> rw [h]
  exact home_cons sc _ x hhome

theorem within_gids (hx : AliasWithin sc cs x) :
    gids sc (candidates sc (x :: cs)) = gids sc (candidates sc cs) := by
  obtain ⟨c, t, hxc, hmint, hfield, hv, hhome, ht⟩ := hx
  rcases candidates_cons sc x cs with h | h <;> rw [h]
  exact gids_cons sc _ x hhome

theorem within_grouped (hx : AliasWithin sc cs x) {g h : Gid}
    (hg : Grouped sc (candidates sc cs) g h) : Grouped sc (candidates sc (x :: cs)) g h := by
  obtain ⟨c, t, hxc, hmint, hfield, hv, hhome, ht⟩ := hx
  rcases candidates_cons sc x cs with e | e <;> rw [e]
  · exact hg
  · exact grouped_cons sc _ x hxc hmint hhome hfield hg

/-- **An alias between gids of one minted collection splits no group**, in any collection. -/
theorem within_keeps_groups (hx : AliasWithin sc cs x) {g h : Gid}
    (hg : canon sc (candidates sc cs) g = canon sc (candidates sc cs) h) :
    canon sc (candidates sc (x :: cs)) g = canon sc (candidates sc (x :: cs)) h :=
  (canon_eq_iff sc _ _ _).mpr (within_grouped hx ((canon_eq_iff sc _ _ _).mp hg))

/-- **An alias between gids of one minted collection never adds a group.** -/
theorem within_count_le (hx : AliasWithin sc cs x) : groupCount sc (x :: cs) ≤ groupCount sc cs :=
  (count_le (within_gids hx) fun _ _ => within_grouped hx).1

/-- **An alias that joins two groups of one minted collection leaves fewer groups.** -/
theorem within_joins_lowers (hx : AliasWithin sc cs x) (henc : x.clock.encodable) {t : Gid}
    (hv : x.value = .ref t)
    (hne : canon sc (candidates sc cs) x.gid ≠ canon sc (candidates sc cs) t) :
    groupCount sc (x :: cs) < groupCount sc cs := by
  have hx' := hx
  obtain ⟨c, t', hxc, hmint, hfield, hv', hhome, ht⟩ := hx'
  rw [hv] at hv'; cases hv'
  have htg : t ≠ x.gid := by rintro rfl; exact hne rfl
  have hcand : candidates sc (x :: cs) = x :: candidates sc cs := by
    have hok : (decide x.clock.encodable && aliasOk x && deletedOk x &&
        (sc.find x.collection).isSome) = true := by
      have hd : ALIAS ≠ DELETED := by decide
      simp [henc, aliasOk, hfield, hv, htg, deletedOk, hd, hxc]
    simp only [candidates, List.filter_cons, hok, ↓reduceIte]
  have hj : Grouped sc (candidates sc (x :: cs)) x.gid t := by
    rw [hcand]; exact grouped_cons_edge sc _ x hxc hmint hhome hfield hv ht
  have hga := grouped_canon sc (candidates sc cs) x.gid
  have hgb := grouped_canon sc (candidates sc cs) t
  have hj' := (canon_eq_iff sc (candidates sc (x :: cs)) _ _).mpr hj
  have hea := (canon_eq_iff sc (candidates sc (x :: cs)) _ _).mpr (within_grouped hx hga)
  have heb := (canon_eq_iff sc (candidates sc (x :: cs)) _ _).mpr (within_grouped hx hgb)
  have hmem : ∀ g, home sc (candidates sc cs) g = some x.collection →
      canon sc (candidates sc cs) g ∈ gids sc (candidates sc cs) := fun g hg =>
    mem_gids_of_home sc _ ((home_canon sc _ g).trans hg)
  refine (count_le (within_gids hx) fun _ _ => within_grouped hx).2 ?_
  rcases Nat.lt_or_gt_of_ne hne with hlt | hlt
  · refine ⟨canon sc (candidates sc cs) t, hmem t ht, canon_canon sc _ t, fun h => ?_⟩
    have := canon_le sc (candidates sc (x :: cs)) (canon sc (candidates sc cs) x.gid)
    dsimp only [Gid] at *
    omega
  · refine ⟨canon sc (candidates sc cs) x.gid, hmem _ hhome, canon_canon sc _ x.gid, fun h => ?_⟩
    have := canon_le sc (candidates sc (x :: cs)) (canon sc (candidates sc cs) t)
    dsimp only [Gid] at *
    omega

/-- **An alias between gids already in one group changes nothing**: neither the view nor any
group. -/
theorem within_same_group (hx : AliasWithin sc cs x)
    (hsame : ∀ t, x.value = .ref t →
      canon sc (candidates sc cs) x.gid = canon sc (candidates sc cs) t) :
    view sc (x :: cs) = view sc cs ∧
      canon sc (candidates sc (x :: cs)) = canon sc (candidates sc cs) := by
  obtain ⟨c, t, hxc, hmint, hfield, hv, hhome, ht⟩ := hx
  rcases candidates_cons sc x cs with e | e
  · exact ⟨by unfold view; rw [e], by rw [e]⟩
  have hG : Grouped sc (x :: candidates sc cs) = Grouped sc (candidates sc cs) := by
    funext g h
    apply propext
    constructor
    · rintro ⟨k, hk⟩
      exact grouped_of_cons sc _ x hxc hmint hhome hfield
        (fun t ht => (canon_eq_iff sc _ _ _).mp (hsame t ht)) k hk
    · exact grouped_cons sc _ x hxc hmint hhome hfield
  have hc : canon sc (x :: candidates sc cs) = canon sc (candidates sc cs) := by
    funext g; unfold canon; rw [hG]
  refine ⟨?_, by rw [e, hc]⟩
  unfold view
  rw [e, inputs_cons sc _ x hxc hmint hhome hfield, hc]
  rfl

theorem within_append {ys : List (Change Value)} (hys : ∀ y ∈ ys, AliasWithin sc cs y) :
    ∀ {x}, AliasWithin sc cs x → AliasWithin sc (ys ++ cs) x := by
  induction ys with
  | nil => exact id
  | cons y ys ih =>
    intro x hx
    have ih' : ∀ {z}, AliasWithin sc cs z → AliasWithin sc (ys ++ cs) z :=
      fun hz => ih (fun z hz => hys z (.tail _ hz)) hz
    have hy := ih' (hys y (.head _))
    obtain ⟨c, t, h1, h2, h3, h4, h5, h6⟩ := ih' hx
    refine ⟨c, t, h1, h2, h3, h4, ?_, ?_⟩ <;> rw [List.cons_append, within_home hy] <;> assumption

open Classical in
/-- One alias: it changes the view only by leaving fewer groups. -/
theorem within_step (hx : AliasWithin sc cs x) :
    (if view sc (x :: cs) = view sc cs then 0 else 1) + groupCount sc (x :: cs) ≤
      groupCount sc cs := by
  have hle := within_count_le hx
  by_cases hsame : ∀ t, x.value = .ref t →
      canon sc (candidates sc cs) x.gid = canon sc (candidates sc cs) t
  · have := (within_same_group hx hsame).1
    split <;> first | omega | contradiction
  · simp only [Classical.not_forall] at hsame
    obtain ⟨t, hv, hne⟩ := hsame
    by_cases henc : x.clock.encodable
    · have := within_joins_lowers hx henc hv hne
      split <;> omega
    · have := view_ignores_unencodable sc x cs henc
      split <;> first | omega | contradiction

/-- **Aliases between gids of one minted collection end**: whatever views they were made from,
in any order and with repeats, at most as many of them change the view as there are groups among
the changes they follow. -/
theorem aliases_within_end : ∀ {xs : List (Change Value)}, (∀ x ∈ xs, AliasWithin sc cs x) →
    viewChanges sc cs xs + groupCount sc (xs ++ cs) ≤ groupCount sc cs
  | [], _ => by simp [viewChanges]
  | x :: xs, h => by
    have ih := aliases_within_end (xs := xs) fun y hy => h y (.tail _ hy)
    have step := within_step (within_append (fun y hy => h y (.tail _ hy)) (h x (.head _)))
    simp only [viewChanges, List.cons_append] at step ⊢
    omega

/-- Aliases between gids of one minted collection, any number, split no group. -/
theorem aliases_within_keep_groups : ∀ {xs : List (Change Value)},
    (∀ x ∈ xs, AliasWithin sc cs x) → ∀ {g h : Gid},
    canon sc (candidates sc cs) g = canon sc (candidates sc cs) h →
    canon sc (candidates sc (xs ++ cs)) g = canon sc (candidates sc (xs ++ cs)) h
  | [], _, _, _, hg => hg
  | x :: _, hxs, _, _, hg =>
    within_keeps_groups (within_append (fun y hy => hxs y (.tail _ hy)) (hxs x (.head _)))
      (aliases_within_keep_groups (fun y hy => hxs y (.tail _ hy)) hg)

/-- Aliases between gids already in one group, any number, change nothing: not the view, and not
the canonical gid of any gid. -/
theorem aliases_within_same_group : ∀ {xs : List (Change Value)},
    (∀ x ∈ xs, AliasWithin sc cs x ∧ ∀ t, x.value = .ref t →
      canon sc (candidates sc cs) x.gid = canon sc (candidates sc cs) t) →
    view sc (xs ++ cs) = view sc cs ∧
      canon sc (candidates sc (xs ++ cs)) = canon sc (candidates sc cs)
  | [], _ => ⟨rfl, rfl⟩
  | x :: rest, hxs => by
    have ih := aliases_within_same_group (xs := rest) fun y hy => hxs y (.tail _ hy)
    have hx := within_append (fun y hy => (hxs y (.tail _ hy)).1) (hxs x (.head _)).1
    have hsame : ∀ t, x.value = .ref t →
        canon sc (candidates sc (rest ++ cs)) x.gid = canon sc (candidates sc (rest ++ cs)) t := by
      intro t ht; rw [ih.2]; exact (hxs x (.head _)).2 t ht
    have := within_same_group hx hsame
    simp only [List.cons_append]
    exact ⟨this.1.trans ih.1, this.2.trans ih.2⟩

end Within

end FongoSync.Full
