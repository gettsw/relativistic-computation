import RFSA.Order

/-!
# CALM-Aware Folding in RFSA

Proves the two halves of CALM (Consistency As Logical Monotonicity) for RFSA:

1. `calm_order_irrelevant`: if `apply` commutes on all pairs, canonical sorting is unnecessary —
   any arrival order yields the exact same state (`l.foldl apply init = replay apply init l`).
2. `calm_early_fold_safe`: when `isMono` events commute with all events (e.g., `Deposit` on
   monotonic-only partition keys disjoint from non-monotonic keys), folding `isMono` events
   immediately on arrival in any order and canonically replaying only `!isMono` events equals
   canonical global replay over all events.
3. `unsafe_early_fold_diverges`: concrete counterexample proving that folding `Deposit` early on
   a key shared with `WithdrawIf` breaks equivalence with canonical replay.
-/

namespace RFSA

/-- Commutative `foldl` is invariant under list permutation. -/
theorem foldl_perm_comm {α σ} (f : σ → α → σ)
    (hcomm : ∀ s a b, f (f s a) b = f (f s b) a)
    {l₁ l₂ : List α} (hp : l₁.Perm l₂) (init : σ) :
    l₁.foldl f init = l₂.foldl f init := by
  induction hp generalizing init with
  | nil => rfl
  | cons _ _ ih => exact ih _
  | swap x y l => simp only [List.foldl_cons, hcomm]
  | trans _ _ ih₁ ih₂ => exact (ih₁ init).trans (ih₂ init)

/-- If `apply` is globally commutative, canonical sorting changes nothing: any delivery order
converges to the canonical replay state. -/
theorem calm_order_irrelevant {σ} (apply : σ → Event → σ)
    (hcomm : ∀ s a b, apply (apply s a) b = apply (apply s b) a)
    (init : σ) (l : List Event) :
    replay apply init l = l.foldl apply init :=
  foldl_perm_comm apply hcomm (List.mergeSort_perm l le) init

/-- Pushing an element `a` past a prefix `r` whose elements all commute with `a`. -/
theorem foldl_comm_elem {α σ} (f : σ → α → σ) (a : α) (r : List α)
    (ha : ∀ s b, b ∈ r → f (f s a) b = f (f s b) a) (s : σ) :
    r.foldl f (f s a) = f (r.foldl f s) a := by
  induction r generalizing s with
  | nil => rfl
  | cons b t ih =>
    simp only [List.foldl_cons]
    rw [ha s b (List.mem_cons_self ..)]
    exact ih (fun s' c hc => ha s' c (List.mem_cons_of_mem _ hc)) (f s b)

/-- Splitting any list into `filter isMono` (folded first) followed by `filter (!isMono)` preserves
`foldl` whenever `isMono` elements commute with all elements. -/
theorem foldl_split_mono {σ} (apply : σ → Event → σ) (isMono : Event → Bool)
    (hcomm : ∀ s m x, isMono m = true → apply (apply s m) x = apply (apply s x) m)
    (l : List Event) (s : σ) :
    l.foldl apply s =
      (l.filter (fun e => !isMono e)).foldl apply ((l.filter isMono).foldl apply s) := by
  induction l generalizing s with
  | nil => rfl
  | cons a t ih =>
    simp only [List.foldl_cons]
    by_cases hm : isMono a = true
    · simp only [List.filter_cons, hm, Bool.not_true, Bool.false_eq_true, ↓reduceIte,
        List.foldl_cons]
      exact ih (apply s a)
    · have hnf : isMono a = false := Bool.eq_false_iff.mpr hm
      simp only [List.filter_cons, hnf, Bool.false_eq_true, ↓reduceIte, Bool.not_false,
        List.foldl_cons]
      rw [ih (apply s a)]
      congr 1
      refine foldl_comm_elem apply a (t.filter isMono) (fun s' b hb => ?_) s
      exact (hcomm s' b a (List.mem_filter.mp hb).2).symm

/-- Filtering a `Pairwise`-sorted list preserves `Pairwise`. -/
theorem pairwise_filter {α} {r : α → α → Prop} {l : List α} (p : α → Bool)
    (hp : l.Pairwise r) : (l.filter p).Pairwise r := by
  induction l with
  | nil => simp
  | cons a t ih =>
    simp only [List.filter_cons]
    cases p a
    · exact ih (List.pairwise_cons.mp hp).2
    · refine List.pairwise_cons.mpr ⟨fun b hb => ?_, ih (List.pairwise_cons.mp hp).2⟩
      exact (List.pairwise_cons.mp hp).1 b (List.mem_filter.mp hb).1

/-- Filtering a sorted canonical list equals canonically sorting the filtered list. -/
theorem canon_filter {l : List Event} (p : Event → Bool)
    (hid : ∀ a ∈ l, ∀ b ∈ l, a.id = b.id → a = b) :
    (canon l).filter p = canon (l.filter p) := by
  have pc := List.mergeSort_perm l le
  have pf := List.mergeSort_perm (l.filter p) le
  apply eq_of_perm_of_pairwise (r := fun a b => le a b = true)
  · intro a ha b hb h1 h2
    have ha' := pc.mem_iff.mp (List.mem_filter.mp ha).1
    have hb' := pc.mem_iff.mp (List.mem_filter.mp hb).1
    apply hid a ha' b hb'
    simp only [le, before, Bool.not_eq_true', decide_eq_false_iff_not] at h1 h2; omega
  · exact (pc.filter p).trans pf.symm
  · exact pairwise_filter p (List.pairwise_mergeSort le_trans' le_total' l)
  · exact List.pairwise_mergeSort le_trans' le_total' (l.filter p)

/-- Two monotonic-only lists with the same elements (a permutation) fold to the same state,
without needing canonical sorting. -/
theorem foldl_mono_perm {σ} (apply : σ → Event → σ) (isMono : Event → Bool)
    (hcomm : ∀ s m x, isMono m = true → apply (apply s m) x = apply (apply s x) m)
    {l₁ l₂ : List Event} (hp : l₁.Perm l₂)
    (hm₁ : ∀ e ∈ l₁, isMono e = true) (init : σ) :
    l₁.foldl apply init = l₂.foldl apply init := by
  induction hp generalizing init with
  | nil => rfl
  | cons x h ih =>
    exact ih (fun e he => hm₁ e (List.mem_cons_of_mem x he)) _
  | @swap x y l =>
    simp only [List.foldl_cons]
    rw [hcomm init y x (hm₁ y (by simp))]
  | @trans l₁ l₂ l₃ h₁₂ h₂₃ ih₁ ih₂ =>
    have hm₂ : ∀ e ∈ l₂, isMono e = true := fun e he => hm₁ e (h₁₂.mem_iff.mpr he)
    exact (ih₁ hm₁ init).trans (ih₂ hm₂ init)

/-- **CALM Early-Fold Safety.** If `isMono` operations commute with all operations (e.g., they live
on monotonic-only partition keys disjoint from non-monotonic keys), folding `isMono` events
immediately on arrival in any order and canonically replaying only `!isMono` events produces the
exact same state as canonical global replay over all events. -/
theorem calm_early_fold_safe {σ} (apply : σ → Event → σ) (isMono : Event → Bool)
    (hcomm : ∀ s m x, isMono m = true → apply (apply s m) x = apply (apply s x) m)
    (hid : ∀ a ∈ l, ∀ b ∈ l, a.id = b.id → a = b)
    (init : σ) :
    replay apply init l =
      replay apply ((l.filter isMono).foldl apply init) (l.filter (fun e => !isMono e)) := by
  unfold replay
  rw [foldl_split_mono apply isMono hcomm (canon l) init]
  rw [canon_filter (fun e => !isMono e) hid]
  congr 1
  have hperm := (List.mergeSort_perm l le).filter isMono
  exact foldl_mono_perm apply isMono hcomm hperm
    (fun e he => (List.mem_filter.mp he).2) init

-- =============================================================================
-- Counterexample: why shared-key naive early folding violates canonical replay
-- =============================================================================

inductive BankOp where
  | deposit (amt : Nat)
  | withdrawIf (amt : Nat)
deriving DecidableEq, Repr

def bankStep (bal : Nat) : BankOp → Nat
  | .deposit a => bal + a
  | .withdrawIf a => if a ≤ bal then bal - a else bal

/-- On a shared account (initial balance 100), folding `Deposit 50` (height 2) early before
`WithdrawIf 120` (height 1) arrives produces balance 30 instead of the canonical 150. -/
theorem unsafe_early_fold_diverges :
    [BankOp.withdrawIf 120, BankOp.deposit 50].foldl bankStep 100 ≠
    [BankOp.deposit 50, BankOp.withdrawIf 120].foldl bankStep 100 := by
  decide

end RFSA
