import RFSA.Order
import RFSA.Protocol
import RFSA.CALM

/-!
# Causal Sharding + Idempotent CALM Cross-Shard Receipts

Proves three safety properties for sharding RFSA across independent 3–7 node cells connected by
CALM-monotonic cross-shard credit receipts:

1. `shard_projection_eq`: operations on disjoint shard keys commute globally, so running each
   shard's canonical replay independently produces the exact same state on that shard's keys as a
   single global canonical replay over all events.
2. `xshard_receipt_irreversible`: once a cross-shard debit `e` is `stable` inside its source
   shard (`Protocol.lean`), no future reachable state in that shard can ever order a new event
   before `e` (`prefix_fixed`), so the emitted credit receipt is permanently valid.
3. `idempotent_credit_converges`: at-least-once cross-shard credit receipts (`deposit` with
   deduplication by `txId`) commute and are idempotent, so any arrival order or duplicate delivery
   converges to the exact same balance (`foldl_perm_comm`).
-/

namespace RFSA

-- =============================================================================
-- 1. Disjoint-shard independence
-- =============================================================================

/-- Update a single key's state in a global key-value map. -/
def onKey {K V : Type} [DecidableEq K] (k : K) (fn : V → V) (st : K → V) : K → V :=
  fun k' => if k' = k then fn (st k) else st k'

/-- Two operations touching distinct keys always commute. -/
theorem onKey_comm {K V : Type} [DecidableEq K] {k₁ k₂ : K} (hne : k₁ ≠ k₂)
    (f₁ f₂ : V → V) (st : K → V) :
    onKey k₁ f₁ (onKey k₂ f₂ st) = onKey k₂ f₂ (onKey k₁ f₁ st) := by
  funext k
  simp only [onKey]
  by_cases h1 : k = k₁ <;> by_cases h2 : k = k₂
  · exact (hne (h1.symm.trans h2)).elim
  · simp [h1, hne]
  · simp [h2, Ne.symm hne]
  · simp [h1, h2]

/-- Projecting a global canonical event list onto shard `s` preserves exact state on every key
owned by shard `s` (`keyShard k = s`). -/
theorem shard_projection_eq {K V : Type} [DecidableEq K]
    (keyShard : K → Nat) (keyOf : Event → K) (opOf : Event → V → V)
    (hid : ∀ a ∈ l, ∀ b ∈ l, a.id = b.id → a = b)
    (s : Nat) (init : K → V) (k : K) (hk : keyShard k = s) :
    replay (fun st e => onKey (keyOf e) (opOf e) st) init l k =
      replay (fun st e => onKey (keyOf e) (opOf e) st) init
        (l.filter (fun e => decide (keyShard (keyOf e) = s))) k := by
  unfold replay
  rw [← canon_filter (fun e => decide (keyShard (keyOf e) = s)) hid]
  suffices h : ∀ (xs : List Event) (st₁ st₂ : K → V),
      (∀ k', keyShard k' = s → st₁ k' = st₂ k') →
      ∀ k', keyShard k' = s →
        xs.foldl (fun st e => onKey (keyOf e) (opOf e) st) st₁ k' =
        (xs.filter (fun e => decide (keyShard (keyOf e) = s))).foldl
          (fun st e => onKey (keyOf e) (opOf e) st) st₂ k' by
    exact h (canon l) init init (fun _ _ => rfl) k hk
  intro xs
  induction xs with
  | nil =>
    intro st₁ st₂ hag k' hk'
    exact hag k' hk'
  | cons a t ih =>
    intro st₁ st₂ hag
    simp only [List.foldl_cons, List.filter_cons]
    by_cases hs : keyShard (keyOf a) = s
    · simp only [decide_eq_true hs]
      refine ih (onKey (keyOf a) (opOf a) st₁) (onKey (keyOf a) (opOf a) st₂) (fun k' hk' => ?_)
      simp only [onKey]
      split
      · rw [hag (keyOf a) hs]
      · exact hag k' hk'
    · simp only [decide_eq_false hs, Bool.false_eq_true, ↓reduceIte]
      refine ih (onKey (keyOf a) (opOf a) st₁) st₂ (fun k' hk' => ?_)
      have hne : k' ≠ keyOf a := fun heq => hs (heq ▸ hk')
      simp only [onKey, hne, ↓reduceIte]
      exact hag k' hk'

-- =============================================================================
-- 2. Cross-shard debit irreversibility (via Protocol.prefix_fixed)
-- =============================================================================

/-- Once a cross-shard debit `e` is `stable` at node `i` inside its source shard (`n` replicas),
any future reachable state `t` (`Steps n s t`) retains the exact same canonical prefix before `e`.
Hence `e`'s debit outcome can never flip after the credit receipt is emitted. -/
theorem xshard_receipt_irreversible {n : Nat} {s t : State} {i : Nat} {e f : Event}
    (hr : Reachable n s) (hs : stable n s i e) (hst : Steps n s t)
    (hf : f ∈ t.D i) (hb : before f e) : f ∈ s.D i :=
  prefix_fixed hr hs hst hf hb

-- =============================================================================
-- 3. Idempotent, commutative cross-shard credit convergence (CALM)
-- =============================================================================

structure CreditState where
  seen : List Nat
  bal : Nat
deriving DecidableEq, Repr

structure Credit where
  txId : Nat
  amt : Nat
deriving DecidableEq, Repr

/-- Apply a cross-shard credit receipt at most once (idempotent CALM deposit). -/
def applyCredit (st : CreditState) (c : Credit) : CreditState :=
  if c.txId ∈ st.seen then st else ⟨c.txId :: st.seen, st.bal + c.amt⟩

/-- Helper: order of `seen` is irrelevant to membership; we state balance convergence cleanly. -/
def creditBal (init : Nat) (cs : List Credit) : Nat :=
  (cs.foldl applyCredit ⟨[], init⟩).bal

/-- Applying the same credit twice leaves the state unchanged. -/
theorem applyCredit_idempotent (st : CreditState) (c : Credit) :
    applyCredit (applyCredit st c) c = applyCredit st c := by
  unfold applyCredit
  by_cases h : c.txId ∈ st.seen
  · simp [h]
  · simp [h, List.mem_cons]

/-- Applying two credits in either order always yields the exact same `bal` and exact same `seen`
membership (permutation equivalence). -/
theorem applyCredit_bal_comm (st : CreditState) (c₁ c₂ : Credit)
    (heq : c₁.txId = c₂.txId → c₁.amt = c₂.amt) :
    (applyCredit (applyCredit st c₁) c₂).bal =
    (applyCredit (applyCredit st c₂) c₁).bal := by
  unfold applyCredit
  by_cases htx : c₁.txId = c₂.txId
  · have ha : c₁.amt = c₂.amt := heq htx
    by_cases h1 : c₁.txId ∈ st.seen <;> by_cases h2 : c₂.txId ∈ st.seen <;>
      simp [htx, ha, h2]
  · by_cases h1 : c₁.txId ∈ st.seen <;> by_cases h2 : c₂.txId ∈ st.seen <;>
      simp [h1, h2, htx, Ne.symm htx, Nat.add_assoc, Nat.add_comm c₁.amt c₂.amt]

/-- Two `CreditState`s with the same `bal` and same `seen` membership behave identically on all
future credits, yielding exact balance invariance under any permutation of credit receipts. -/
def EqCredit (a b : CreditState) : Prop :=
  a.bal = b.bal ∧ ∀ x, x ∈ a.seen ↔ x ∈ b.seen

theorem applyCredit_congr {a b : CreditState} (heq : EqCredit a b) (c : Credit) :
    EqCredit (applyCredit a c) (applyCredit b c) := by
  rcases heq with ⟨hb, hs⟩
  unfold applyCredit
  by_cases hc : c.txId ∈ a.seen
  · have hc' : c.txId ∈ b.seen := (hs c.txId).mp hc
    simp only [hc, hc', ↓reduceIte]
    exact ⟨hb, hs⟩
  · have hc' : c.txId ∉ b.seen := fun h => hc ((hs c.txId).mpr h)
    simp only [hc, hc', ↓reduceIte]
    exact ⟨by simp [hb], fun x => by simp [List.mem_cons, hs x]⟩

theorem foldl_applyCredit_congr {a b : CreditState} (heq : EqCredit a b) (l : List Credit) :
    EqCredit (l.foldl applyCredit a) (l.foldl applyCredit b) := by
  induction l generalizing a b with
  | nil => exact heq
  | cons c t ih => exact ih (applyCredit_congr heq c)

theorem applyCredit_swap_eq (st : CreditState) (c₁ c₂ : Credit)
    (heq : c₁.txId = c₂.txId → c₁.amt = c₂.amt) :
    EqCredit (applyCredit (applyCredit st c₁) c₂) (applyCredit (applyCredit st c₂) c₁) := by
  refine ⟨applyCredit_bal_comm st c₁ c₂ heq, fun x => ?_⟩
  unfold applyCredit
  by_cases h1 : c₁.txId ∈ st.seen <;> by_cases h2 : c₂.txId ∈ st.seen
  · simp [h1, h2]
  · simp [h1, h2, List.mem_cons]
  · simp [h1, h2, List.mem_cons]
  · by_cases htx : c₁.txId = c₂.txId
    · simp [h2, htx, List.mem_cons]
    · simp [h1, h2, htx, Ne.symm htx, List.mem_cons, or_left_comm]

/-- **Idempotent Credit Convergence.** Any arrival permutation of cross-shard credit receipts
(with consistent `txId → amt`) converges to the exact same balance on the destination shard. -/
theorem idempotent_credit_converges (init : Nat) {l₁ l₂ : List Credit} (hp : l₁.Perm l₂)
    (huniq : ∀ c₁ ∈ l₁, ∀ c₂ ∈ l₁, c₁.txId = c₂.txId → c₁.amt = c₂.amt) :
    creditBal init l₁ = creditBal init l₂ := by
  unfold creditBal
  suffices h : ∀ {l₁ l₂ : List Credit}, l₁.Perm l₂ →
      (∀ c₁ ∈ l₁, ∀ c₂ ∈ l₁, c₁.txId = c₂.txId → c₁.amt = c₂.amt) →
      ∀ {a b : CreditState}, EqCredit a b →
      EqCredit (l₁.foldl applyCredit a) (l₂.foldl applyCredit b) from
    (h hp huniq ⟨rfl, fun _ => Iff.rfl⟩).1
  intro l₁ l₂ hperm
  induction hperm with
  | nil => intro _ a b hab; exact hab
  | cons c _ ih =>
    intro hu a b hab
    exact ih (fun c₁ h₁ c₂ h₂ => hu c₁ (List.mem_cons_of_mem c h₁) c₂ (List.mem_cons_of_mem c h₂))
      (applyCredit_congr hab c)
  | @swap c₂ c₁ t =>
    intro hu a b hab
    simp only [List.foldl_cons]
    have hce : c₁.txId = c₂.txId → c₁.amt = c₂.amt :=
      hu c₁ (by simp) c₂ (by simp)
    have h1 := foldl_applyCredit_congr (applyCredit_swap_eq a c₁ c₂ hce) t
    have h2 := foldl_applyCredit_congr
      (applyCredit_congr (applyCredit_congr hab c₂) c₁) t
    exact ⟨h1.1.trans h2.1, fun x => (h1.2 x).trans (h2.2 x)⟩
  | @trans _ l₂ _ h₁₂ _ ih₁ ih₂ =>
    intro hu a b hab
    have hu₂ : ∀ c₁ ∈ l₂, ∀ c₂ ∈ l₂, c₁.txId = c₂.txId → c₁.amt = c₂.amt :=
      fun c₁ hc₁ c₂ hc₂ => hu c₁ (h₁₂.mem_iff.mpr hc₁) c₂ (h₁₂.mem_iff.mpr hc₂)
    have h1 := ih₁ hu hab
    have h2 := ih₂ hu₂ (a := b) (b := b) ⟨rfl, fun _ => Iff.rfl⟩
    exact ⟨h1.1.trans h2.1, fun x => (h1.2 x).trans (h2.2 x)⟩

end RFSA
