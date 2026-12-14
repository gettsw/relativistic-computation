/-!
# The canonical order

Every replica sorts its events by (height, author, id) and applies them in that order
(`Ledger::sorted` in rfsa-daemon/src/core/ledger.rs). This file proves that two replicas holding
the same events compute the same state, whatever order the events arrived in.
-/

namespace RFSA

/-- An event as the ordering sees it. `id` stands for the SHA-256 hash, `parents` for the parent
hashes; the payload is opaque here. -/
structure Event where
  id : Nat
  author : Nat
  height : Nat
  parents : List Nat
deriving DecidableEq, Repr

/-- The canonical order, strict: height, then author, then id. -/
def before (a b : Event) : Prop :=
  a.height < b.height ∨ a.height = b.height ∧ (a.author < b.author ∨ a.author = b.author ∧ a.id < b.id)

instance : DecidableRel before := fun a b => by unfold before; infer_instance

/-- The comparison the sort uses: `a` may go first unless `b` must. -/
def le (a b : Event) : Bool := !decide (before b a)

theorem le_trans' (a b c : Event) : le a b → le b c → le a c := by
  simp only [le, before, Bool.not_eq_true', decide_eq_false_iff_not]; omega

theorem le_total' (a b : Event) : (le a b || le b a) = true := by
  simp only [le, before, Bool.or_eq_true, Bool.not_eq_true', decide_eq_false_iff_not]; omega

/-- Two lists with the same elements, both sorted by a relation that is antisymmetric on them,
are equal. -/
theorem eq_of_perm_of_pairwise {α} {r : α → α → Prop} {l₁ l₂ : List α}
    (anti : ∀ a ∈ l₁, ∀ b ∈ l₁, r a b → r b a → a = b)
    (hp : l₁.Perm l₂) (h₁ : l₁.Pairwise r) (h₂ : l₂.Pairwise r) : l₁ = l₂ := by
  induction l₁ generalizing l₂ with
  | nil => exact (List.nil_perm.mp hp).symm
  | cons a t ih =>
    cases l₂ with
    | nil => exact absurd hp.length_eq (by simp)
    | cons b u =>
      have hab : a = b := by
        refine Classical.byContradiction fun hne => ?_
        have hb : b ∈ t := by
          have := hp.mem_iff.mpr (List.mem_cons_self ..)
          simp only [List.mem_cons] at this
          exact this.resolve_left (Ne.symm hne)
        have ha : a ∈ u := by
          have := hp.mem_iff.mp (List.mem_cons_self ..)
          simp only [List.mem_cons] at this
          exact this.resolve_left hne
        exact hne (anti a (List.mem_cons_self ..) b (List.mem_cons_of_mem _ hb)
          (List.rel_of_pairwise_cons h₁ hb) (List.rel_of_pairwise_cons h₂ ha))
      subst hab
      congr 1
      exact ih (fun x hx y hy => anti x (List.mem_cons_of_mem _ hx) y (List.mem_cons_of_mem _ hy))
        hp.cons_inv h₁.of_cons h₂.of_cons

/-- The canonical order of a replica's events. -/
def canon (l : List Event) : List Event := l.mergeSort le

/-- A replica's state: every event applied in canonical order. `apply` is any Lean function, so
it is deterministic, which is what `StateMachine::apply` requires in rfsa-daemon/src/sm.rs. -/
def replay {σ} (apply : σ → Event → σ) (init : σ) (l : List Event) : σ :=
  (canon l).foldl apply init

theorem canon_eq {l₁ l₂ : List Event} (hp : l₁.Perm l₂)
    (hid : ∀ a ∈ l₁, ∀ b ∈ l₁, a.id = b.id → a = b) : canon l₁ = canon l₂ := by
  have p₁ := List.mergeSort_perm l₁ le
  have p₂ := List.mergeSort_perm l₂ le
  apply eq_of_perm_of_pairwise (r := fun a b => le a b = true)
  · intro a ha b hb h1 h2
    apply hid a (p₁.mem_iff.mp ha) b (p₁.mem_iff.mp hb)
    simp only [le, before, Bool.not_eq_true', decide_eq_false_iff_not] at h1 h2; omega
  · exact p₁.trans (hp.trans p₂.symm)
  · exact List.pairwise_mergeSort le_trans' le_total' l₁
  · exact List.pairwise_mergeSort le_trans' le_total' l₂

/-- **Convergence.** Two replicas that hold the same events, each once, reach the same state,
whatever order the events arrived in. The only assumption is that no two different events share
an id: SHA-256 has no collisions. -/
theorem converge {σ} (apply : σ → Event → σ) (init : σ) {l₁ l₂ : List Event}
    (d₁ : l₁.Nodup) (d₂ : l₂.Nodup) (same : ∀ e, e ∈ l₁ ↔ e ∈ l₂)
    (hid : ∀ a ∈ l₁, ∀ b ∈ l₁, a.id = b.id → a = b) :
    replay apply init l₁ = replay apply init l₂ := by
  unfold replay
  rw [canon_eq ((List.perm_ext_iff_of_nodup d₁ d₂).mpr same) hid]

end RFSA
