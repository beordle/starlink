import Quint

/-! `specs/identity.qnt` 的四条安全性质对任意账号集合 `ACCOUNTS`、任意密钥集合 `KEYS`、
任意传播窗口 `MAX_PROPAGATION` 与任意多步都成立。 -/

quint_module "../identity.qnt" (main := identityProtocol)
  (invariants := [noUnapprovedActivation, atMostOneActiveKey, revokedHasNoActiveKey, connectionsBounded])

#gen_steps

open Quint

structure Inv (ACCOUNTS : Set Int) (KEYS : Set Int) (MAX_PROPAGATION : Int) (s : State_) : Prop where
  enrollments_dom : ∀ k, k ∈ s.enrollments ↔ k ∈ KEYS
  keyStatus_dom : ∀ k, k ∈ s.keyStatus ↔ k ∈ KEYS
  active_nonzero : s.activeKey ≠ 0 →
    s.activeKey ∈ KEYS ∧
    s.agentEnrolled = true ∧
    s.agentRevoked = false ∧
    s.agentOwner ∈ ACCOUNTS ∧
    Map.get s.keyStatus s.activeKey = "active"
  enrolled_owner : s.agentEnrolled = true → s.agentOwner ∈ ACCOUNTS
  revoked_state : s.agentRevoked = true → s.agentEnrolled = true ∧ s.activeKey = 0
  only_activeKey : ∀ k ∈ KEYS,
    Map.get s.keyStatus k = "active" →
      k ≠ 0 ∧
      s.agentEnrolled = true ∧
      s.agentRevoked = false ∧
      k = s.activeKey ∧
      s.agentOwner ∈ ACCOUNTS
  approved_inv : ∀ k ∈ KEYS,
    let e := Map.get s.enrollments k
    (e.status = "approved" → e.approvedBy ∈ ACCOUNTS) ∧
    (e.status = "activated" →
      e.approvedBy ∈ ACCOUNTS ∧
      (e.expectedAccount = 0 ∨ e.approvedBy = e.expectedAccount) ∧
      s.agentEnrolled = true ∧
      e.approvedBy = s.agentOwner)
  conns_inv : ∀ c ∈ s.connections,
    c.key ∈ KEYS ∧
    1 ≤ c.propagationLeft ∧
    c.propagationLeft ≤ MAX_PROPAGATION ∧
    Map.get s.keyStatus c.key ≠ "unused" ∧
    Map.get s.keyStatus c.key ≠ "enrolling"

theorem reachable_inv : ∀ {ACCOUNTS KEYS MAX_PROPAGATION}
    (th : Theory ACCOUNTS KEYS MAX_PROPAGATION) s,
    (relationalTransitionSystem ACCOUNTS KEYS MAX_PROPAGATION).reachable th s →
    Inv ACCOUNTS KEYS MAX_PROPAGATION s.s := by
  intro ACCOUNTS KEYS MAX_PROPAGATION
  refine reachable_induction
    (fun _ st => Inv ACCOUNTS KEYS MAX_PROPAGATION st.s)
    (fun _ _ _ h => by cases h; constructor <;> grind [NO_ENROLLMENT])
    (fun _ st _ _ inv h => by
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      cases h <;> constructor <;> grind [NO_ENROLLMENT, isConnStale, hasStaleConnection])

theorem noUnapprovedActivation_holds : holds% noUnapprovedActivation := by
  intro ACCOUNTS KEYS MAX_PROPAGATION th s h
  have inv := reachable_inv th s h
  simp [noUnapprovedActivation]
  intro k hk hact
  obtain ⟨h1, h2, h3, h4⟩ := (inv.approved_inv k hk).2 hact
  exact ⟨⟨⟨h1, h2⟩, h3⟩, h4⟩

theorem atMostOneActiveKey_holds : holds% atMostOneActiveKey := by
  intro ACCOUNTS KEYS MAX_PROPAGATION th s h
  have inv := reachable_inv th s h
  simp [atMostOneActiveKey]
  intro k hk hact
  obtain ⟨_, h1, h2, h3, h4⟩ := inv.only_activeKey k hk hact
  exact ⟨⟨⟨h1, h2⟩, h3⟩, h4⟩

theorem revokedHasNoActiveKey_holds : holds% revokedHasNoActiveKey := by
  intro ACCOUNTS KEYS MAX_PROPAGATION th s h
  have inv := reachable_inv th s h
  simp [revokedHasNoActiveKey]
  intro hrev
  refine ⟨(inv.revoked_state hrev).2, ?_⟩
  intro k hk hact
  obtain ⟨_, _, hnr, _, _⟩ := inv.only_activeKey k hk hact
  exact Bool.false_ne_true (hnr.symm.trans hrev)

theorem connectionsBounded_holds : holds% connectionsBounded := by
  intro ACCOUNTS KEYS MAX_PROPAGATION th s h
  have inv := reachable_inv th s h
  simp [connectionsBounded]
  intro c hc
  obtain ⟨h1, h2, h3, h4, h5⟩ := inv.conns_inv c hc
  exact ⟨⟨⟨⟨h1, h2⟩, h3⟩, h4⟩, h5⟩
