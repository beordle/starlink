import Quint

/-! `specs/deletion.qnt` 的三条性质对任意多个对象、任意多次故障、任意多步都成立。

归纳不变量在三条性质之外只多一条：编排方读到“到期”时，用户确实同意过。同意不会被收回，
所以网关后来从备份恢复也不影响它。 -/

quint_module "../deletion.qnt" (main := deletionProtocol)
  (invariants := [deletedOnlyWithConsent, openSessionIsWhole, endedStaysEnded])

#gen_steps

structure Inv {OBJECTS FAULTS} (s : State (FieldAbstractType OBJECTS FAULTS)) : Prop where
  expired : s.s.expired = true → s.s.consented = true
  due : s.s.known.due = true → s.s.consented = true
  ended : s.s.ended = true → s.s.consented = true
  whole : ¬ s.s.ended = true → ∀ o ∈ s.s.committed, o ∈ s.s.objects
  closed : s.s.ended = true → s.s.committed = Quint.Set.ofList []

theorem reachable_inv : ∀ {OBJECTS FAULTS} (th : Theory OBJECTS FAULTS) s,
    (relationalTransitionSystem OBJECTS FAULTS).reachable th s → Inv s :=
  reachable_induction (fun _ s => Inv s)
    (fun _ _ _ h => by cases h; constructor <;> grind)
    (fun _ _ _ _ inv h => by obtain ⟨_, _, _, _, _⟩ := inv; cases h <;> constructor <;> grind)

theorem deletedOnlyWithConsent_holds : holds% deletedOnlyWithConsent := by
  intro _ _ th s h
  have inv := (reachable_inv th s h).ended
  simp [deletedOnlyWithConsent]
  exact inv

theorem openSessionIsWhole_holds : holds% openSessionIsWhole := by
  intro _ _ th s h
  have inv := (reachable_inv th s h).whole
  simp at inv
  simp [openSessionIsWhole]
  exact inv

theorem endedStaysEnded_holds : holds% endedStaysEnded := by
  intro _ _ th s h
  have inv := (reachable_inv th s h).closed
  simp [endedStaysEnded]
  exact inv
