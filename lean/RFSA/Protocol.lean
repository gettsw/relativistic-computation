import RFSA.Order

/-!
# The protocol, and why folding is safe

A model of rfsa-daemon/src/core/node.rs with a fixed membership of `n` honest nodes:

* `emit`: node `j` creates an event above everything it holds (`Node::emit`);
* `deliver`: some node receives an event that exists (`Node::deliver`);
* `send`: node `j` advertises what it holds (`Node::advertise`); messages may be delayed, dropped
  or duplicated, since a sent advert stays available forever;
* `recv`: node `i` takes an advert from `j` once it holds everything in it, and from then on
  knows `j` holds those events (`Node::on_frontier`).

`Node::compact` folds an event into the checkpoint once every other member is known to hold it
(`prune::is_stable`). `prefix_fixed` proves that is safe: after that point nothing can ever be
sorted in front of the event at that node, so its checkpoint never has to change.

Left out of the model: eviction, joining, voided writes, crash recovery, and anything a dishonest
peer could send. Every proof relies on a child's height being above its parents'; the daemon drops
events that break this (`Node::deliver`, counted as `bad_height`).
-/

namespace RFSA

/-- The highest height in a list of events, 0 if empty. -/
def maxH : List Event → Nat
  | [] => 0
  | e :: l => max e.height (maxH l)

theorem le_maxH {e : Event} : ∀ {l : List Event}, e ∈ l → e.height ≤ maxH l
  | _ :: l, .head _ => by simp only [maxH]; omega
  | a :: l, .tail _ h => by have := le_maxH h; simp only [maxH]; omega

structure State where
  /-- every event ever created -/
  E : List Event
  /-- `D j`: the events node `j` has delivered -/
  D : Nat → List Event
  /-- `known i j`: the events node `i` knows node `j` holds -/
  known : Nat → Nat → List Event
  /-- adverts sent: (from `j`, to `i`, what `j` held when it sent it) -/
  M : List (Nat × Nat × List Event)

def init : State := ⟨[], fun _ => [], fun _ _ => [], []⟩

inductive Step (n : Nat) : State → State → Prop
  | emit (s : State) (ev : Event) :
      ev.author < n →
      ev.height = maxH (s.D ev.author) + 1 →
      (∀ x ∈ ev.parents, ∃ q ∈ s.D ev.author, q.id = x) →
      (∀ a ∈ s.E, a.id ≠ ev.id) →
      Step n s { s with E := ev :: s.E,
                        D := fun k => if k = ev.author then ev :: s.D k else s.D k }
  | deliver (s : State) (i : Nat) (f : Event) :
      f ∈ s.E →
      Step n s { s with D := fun k => if k = i then f :: s.D k else s.D k }
  | send (s : State) (j i : Nat) :
      Step n s { s with M := (j, i, s.D j) :: s.M }
  | recv (s : State) (j i : Nat) (A : List Event) :
      (j, i, A) ∈ s.M → (∀ e ∈ A, e ∈ s.D i) →
      Step n s { s with known := fun a b => if a = i ∧ b = j then A ++ s.known a b else s.known a b }

inductive Reachable (n : Nat) : State → Prop
  | init : Reachable n init
  | step {s s'} : Reachable n s → Step n s s' → Reachable n s'

/-- Zero or more steps. -/
inductive Steps (n : Nat) : State → State → Prop
  | refl {s} : Steps n s s
  | tail {s t u} : Steps n s t → Step n t u → Steps n s u

/-- What holds in every reachable state. `msg` and `above` carry the argument: an advert from `j`
lists everything `j` had written when it sent it, so whatever `j` writes later is higher. -/
structure Inv (n : Nat) (s : State) : Prop where
  authors : ∀ f ∈ s.E, f.author < n
  sub : ∀ j, ∀ e ∈ s.D j, e ∈ s.E
  ids : ∀ a ∈ s.E, ∀ b ∈ s.E, a.id = b.id → a = b
  closed : ∀ f ∈ s.E, ∀ x ∈ f.parents, ∃ q ∈ s.E, q.id = x
  causal : ∀ f ∈ s.E, ∀ p ∈ s.E, p.id ∈ f.parents → p.height < f.height
  own : ∀ f ∈ s.E, f ∈ s.D f.author
  held : ∀ i j, ∀ e ∈ s.known i j, e ∈ s.D j
  msg : ∀ j i A, (j, i, A) ∈ s.M → (∀ e ∈ A, e ∈ s.D j) ∧
    ∀ f ∈ s.E, f.author = j → f ∉ A → ∀ e ∈ A, e.height < f.height
  above : ∀ i j, ∀ e ∈ s.known i j, ∀ f ∈ s.E, f.author = j → f ∉ s.D i → e.height < f.height

variable {n : Nat} {s s' t : State} {e f : Event} {i : Nat}

theorem inv_init : Inv n init := by
  constructor <;> simp [init]

/-- Adding `x` to one node's list keeps everything every node had. -/
theorem mem_upd {D : Nat → List Event} {j k : Nat} {x e : Event} (h : e ∈ D k) :
    e ∈ (if k = j then x :: D k else D k) := by
  split <;> simp [h]

theorem inv_step (h : Inv n s) (st : Step n s s') : Inv n s' := by
  cases st with
  | emit ev hn hh hpar hfresh =>
    have below : ∀ e ∈ s.D ev.author, e.height < ev.height := fun e he => by
      have := le_maxH he; omega
    have notE : ∀ q ∈ s.E, q.id = ev.id → False := fun q hq hid => hfresh q hq hid
    constructor
    · intro f hf
      replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · exact hn
      · exact h.authors f hf
    · intro j e he
      dsimp only at he
      split at he
      · replace he := List.mem_cons.mp he; rcases he with rfl | he
        · exact List.mem_cons_self ..
        · exact List.mem_cons_of_mem _ (h.sub _ e he)
      · exact List.mem_cons_of_mem _ (h.sub _ e he)
    · intro a ha b hb hab
      replace ha := List.mem_cons.mp ha; replace hb := List.mem_cons.mp hb
      rcases ha with rfl | ha <;> rcases hb with rfl | hb
      · rfl
      · exact (notE b hb hab.symm).elim
      · exact (notE a ha hab).elim
      · exact h.ids a ha b hb hab
    · intro f hf x hx
      replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · obtain ⟨q, hq, rfl⟩ := hpar x hx
        exact ⟨q, List.mem_cons_of_mem _ (h.sub _ q hq), rfl⟩
      · obtain ⟨q, hq, hqx⟩ := h.closed f hf x hx
        exact ⟨q, List.mem_cons_of_mem _ hq, hqx⟩
    · intro f hf p hp hpf
      replace hf := List.mem_cons.mp hf; replace hp := List.mem_cons.mp hp
      rcases hf with rfl | hf <;> rcases hp with rfl | hp
      · obtain ⟨q, hq, hqx⟩ := hpar _ hpf
        exact (notE q (h.sub _ q hq) hqx).elim
      · obtain ⟨q, hq, hqx⟩ := hpar _ hpf
        rw [← h.ids q (h.sub _ q hq) p hp hqx]
        exact below q hq
      · obtain ⟨q, hq, hqx⟩ := h.closed f hf _ hpf
        exact (notE q hq hqx).elim
      · exact h.causal f hf p hp hpf
    · intro f hf
      dsimp only
      replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · simp
      · exact mem_upd (h.own f hf)
    · intro i j e he
      exact mem_upd (h.held i j e he)
    · intro j i A hA
      obtain ⟨h1, h2⟩ := h.msg j i A hA
      refine ⟨fun e he => mem_upd (h1 e he), fun f hf hfa hfA e he => ?_⟩
      replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · subst hfa; exact below e (h1 e he)
      · exact h2 f hf hfa hfA e he
    · intro i j e he f hf hfa hfi
      replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · subst hfa; exact below e (h.held i _ e he)
      · exact h.above i j e he f hf hfa (fun hm => hfi (mem_upd hm))
  | deliver k g hg =>
    constructor
    · exact h.authors
    · intro j e he
      dsimp only at he
      split at he
      · replace he := List.mem_cons.mp he; rcases he with rfl | he
        · exact hg
        · exact h.sub _ e he
      · exact h.sub _ e he
    · exact h.ids
    · exact h.closed
    · exact h.causal
    · exact fun f hf => mem_upd (h.own f hf)
    · exact fun i j e he => mem_upd (h.held i j e he)
    · intro j i A hA
      obtain ⟨h1, h2⟩ := h.msg j i A hA
      exact ⟨fun e he => mem_upd (h1 e he), h2⟩
    · exact fun i j e he f hf hfa hfi => h.above i j e he f hf hfa (fun hm => hfi (mem_upd hm))
  | send j k =>
    refine ⟨h.authors, h.sub, h.ids, h.closed, h.causal, h.own, h.held, ?_, h.above⟩
    intro j' i A hA
    rcases List.mem_cons.mp hA with hA | hA
    · simp only [Prod.mk.injEq] at hA
      obtain ⟨rfl, rfl, rfl⟩ := hA
      exact ⟨fun e he => he, fun f hf hfa hfA => (hfA (hfa ▸ h.own f hf)).elim⟩
    · exact h.msg j' i A hA
  | recv j k A hA hAk =>
    obtain ⟨h1, h2⟩ := h.msg j k A hA
    refine ⟨h.authors, h.sub, h.ids, h.closed, h.causal, h.own, ?_, h.msg, ?_⟩
    · intro a b e he
      dsimp only at he
      split at he
      · rename_i hab
        obtain ⟨rfl, rfl⟩ := hab
        rcases List.mem_append.mp he with he | he
        · exact h1 e he
        · exact h.held _ _ e he
      · exact h.held a b e he
    · intro a b e he f hf hfa hfi
      dsimp only at he
      split at he
      · rename_i hab
        obtain ⟨rfl, rfl⟩ := hab
        rcases List.mem_append.mp he with he | he
        · exact h2 f hf hfa (fun hm => hfi (hAk f hm)) e he
        · exact h.above _ _ e he f hf hfa hfi
      · exact h.above a b e he f hf hfa hfi

theorem Reachable.inv (hr : Reachable n s) : Inv n s := by
  induction hr with
  | init => exact inv_init
  | step _ st ih => exact inv_step ih st

theorem Steps.reachable (hr : Reachable n s) (hst : Steps n s t) : Reachable n t := by
  induction hst with
  | refl => exact hr
  | tail _ st ih => exact .step ih st

/-- **Causality.** A parent always sorts before its child. -/
theorem parent_before {p : Event} (hr : Reachable n s) (hf : f ∈ s.E) (hp : p ∈ s.E)
    (hpf : p.id ∈ f.parents) : before p f :=
  Or.inl (hr.inv.causal f hf p hp hpf)

/-- Node `i` holds `e` and knows every other member does too (`prune::is_stable`). -/
def stable (n : Nat) (s : State) (i : Nat) (e : Event) : Prop :=
  e ∈ s.D i ∧ ∀ j < n, j ≠ i → e ∈ s.known i j

theorem stable_step (st : Step n s s') (hs : stable n s i e) : stable n s' i e := by
  obtain ⟨hd, hk⟩ := hs
  cases st with
  | emit => exact ⟨mem_upd hd, hk⟩
  | deliver => exact ⟨mem_upd hd, hk⟩
  | send => exact ⟨hd, hk⟩
  | recv =>
    refine ⟨hd, fun j hj hji => ?_⟩
    dsimp only
    split
    · exact List.mem_append_right _ (hk j hj hji)
    · exact hk j hj hji

theorem stable_steps (hs : stable n s i e) (hst : Steps n s t) : stable n t i e := by
  induction hst with
  | refl => exact hs
  | tail _ st ih => exact stable_step st ih

/-- Every event that exists but `i` hasn't delivered is higher than a stable event. -/
theorem stable_below (hr : Reachable n s) (hs : stable n s i e) (hf : f ∈ s.E)
    (hfi : f ∉ s.D i) : e.height < f.height := by
  have h := hr.inv
  by_cases hfa : f.author = i
  · exact (hfi (hfa ▸ h.own f hf)).elim
  · exact h.above i f.author e (hs.2 _ (h.authors f hf) hfa) f hf rfl hfi

/-- One step: whatever `i` newly holds is higher than a stable event. -/
theorem new_above (hr : Reachable n s) (hs : stable n s i e) (st : Step n s s')
    (hf : f ∈ s'.D i) (hfi : f ∉ s.D i) : e.height < f.height := by
  cases st with
  | emit ev _ hh =>
    dsimp only at hf
    split at hf
    · rename_i hi
      replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · have := le_maxH (hi ▸ hs.1); omega
      · exact (hfi hf).elim
    · exact (hfi hf).elim
  | deliver k g hg =>
    dsimp only at hf
    split at hf
    · replace hf := List.mem_cons.mp hf; rcases hf with rfl | hf
      · exact stable_below hr hs hg hfi
      · exact (hfi hf).elim
    · exact (hfi hf).elim
  | send => exact (hfi hf).elim
  | recv => exact (hfi hf).elim

/-- Any number of steps later: whatever `i` has come to hold is higher than a stable event. -/
theorem later_above (hr : Reachable n s) (hs : stable n s i e) (hst : Steps n s t)
    (hf : f ∈ t.D i) (hfi : f ∉ s.D i) : e.height < f.height := by
  induction hst generalizing f with
  | refl => exact (hfi hf).elim
  | @tail m _ hst st ih =>
    by_cases hm : f ∈ m.D i
    · exact ih hm hfi
    · exact new_above (hst.reachable hr) (stable_steps hs hst) st hf hm

/-- **Folding is safe.** Once `e` is stable at `i`, every event `i` will ever sort before `e` is
one it already holds. So the checkpoint `i` folds up to `e` never changes. -/
theorem prefix_fixed (hr : Reachable n s) (hs : stable n s i e) (hst : Steps n s t)
    (hf : f ∈ t.D i) (hb : before f e) : f ∈ s.D i :=
  Classical.byContradiction fun hfi => by
    have := later_above hr hs hst hf hfi
    unfold before at hb
    omega

end RFSA
