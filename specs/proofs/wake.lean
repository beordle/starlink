import Quint

/-! `specs/wake.qnt` 的四条安全性质对任意指令集合、任意次启停/断连/切换、任意多步都成立。

归纳不变量核心：
1. 断连时在途请求、消息队列和 `claimed` 行均为空；
2. 连线时，`lastStateBusy s.hostBusy s.messages` 恰好等于 `s.work ≠ ∅`，且所有 `claimed` 行都在 `requests` 或 `messages` 的 `reply` 中（且二者互斥、每条 `reply` 在队列中至多出现一次）；
3. 只要某个 `c ∈ s.work` 不再是 `claimed`/`unconfirmed`，`s.hostBusy` 必为 `true` 且队列中再无 `state(busy=false)`；
4. 队列里每条针对 `c ∈ s.work` 的 `reply` 之前必然已把忙闲置为 `true`，且之后再无 `state(busy=false)`。 -/

quint_module "../wake.qnt" (main := wakeProtocol)
  (invariants := [workKeepsBrainNeeded, quietBrainMaySleep, readyIsDispatched, committedIsTrue])

#gen_steps

open Quint

abbrev rowOf (s : State_) (c : String) : String := Map.get s.rows c

def lastStateBusy (busy : Bool) : _root_.List Message → Bool
  | [] => busy
  | m :: ms => lastStateBusy (if m.kind = "state" then m.busy else busy) ms

theorem lastStateBusy_append (busy : Bool) (xs ys : _root_.List Message) :
    lastStateBusy busy (xs ++ ys) = lastStateBusy (lastStateBusy busy xs) ys := by
  induction xs generalizing busy with
  | nil => rfl
  | cons m ms ih => exact ih _

theorem lastStateBusy_state (busy : Bool) (xs : _root_.List Message) (b : Bool) :
    lastStateBusy busy (xs ++ [{ kind := "state", cmd := "", busy := b }]) = b := by
  rw [lastStateBusy_append]; rfl

theorem lastStateBusy_reply (busy : Bool) (xs : _root_.List Message) (c : String) (b : Bool) :
    lastStateBusy busy (xs ++ [{ kind := "reply", cmd := c, busy := b }]) = lastStateBusy busy xs := by
  rw [lastStateBusy_append]; rfl

structure Inv (s : State_) : Prop where
  sub_dom : ∀ c ∈ s.submits, c ∈ s.rows
  work_sub : ∀ c ∈ s.work, c ∈ s.submits ∧ c ∈ s.receipts
  req_claimed : ∀ c ∈ s.requests, c ∈ s.rows ∧ s.connected = true ∧ rowOf s c = "claimed"
  msg_kind : ∀ m ∈ s.messages, s.connected = true ∧
    (m.kind = "state" ∨ m.kind = "reply" ∧ m.cmd ∈ s.rows ∧
      m.cmd ∈ s.receipts ∧ rowOf s m.cmd = "claimed" ∧ m.cmd ∉ s.requests)
  reply_unique : ∀ pre m suf, s.messages = pre ++ m :: suf → m.kind = "reply" →
    ∀ x ∈ suf, x.kind = "reply" → x.cmd ≠ m.cmd
  committed_rcpt : ∀ c ∈ s.rows, rowOf s c = "committed" → c ∈ s.receipts
  offline_clean : s.connected = false → s.requests = Set.ofList [] ∧ s.messages = [] ∧
    ∀ c ∈ s.rows, rowOf s c ≠ "claimed"
  ready_claimed : s.connected = true → ∀ c ∈ s.rows, isReady s c = true → rowOf s c = "claimed"
  claimed_tracked : ∀ c ∈ s.rows, rowOf s c = "claimed" →
    c ∈ s.requests ∨ ∃ m ∈ s.messages, m.kind = "reply" ∧ m.cmd = c
  state_matches_work : s.connected = true →
    lastStateBusy s.hostBusy s.messages = decide (s.work ≠ Set.ofList [])
  work_busy_or_inflight : ∀ c ∈ s.work,
    rowOf s c = "claimed" ∨ rowOf s c = "unconfirmed" ∨
    (s.hostBusy = true ∧ ∀ m ∈ s.messages, m.kind = "state" → m.busy = true)
  reply_work_fence : ∀ pre m suf, s.messages = pre ++ m :: suf →
    m.kind = "reply" → m.cmd ∈ s.work →
    lastStateBusy s.hostBusy pre = true ∧ ∀ x ∈ suf, x.kind = "state" → x.busy = true

@[grind =] theorem isOpen_iff (st : String) :
    isOpen st = true ↔ st = "pending" ∨ st = "claimed" ∨ st = "unconfirmed" := by
  simp [isOpen]

@[grind =] theorem isHeld_iff (s : State_) (c : String) :
    isHeld s c = true ↔ rowOf s c = "pending" ∧ c ∈ s.submits ∧ s.machineOnline = false := by
  simp [isHeld, rowOf, and_assoc]

@[grind =] theorem isReady_iff (s : State_) (c : String) :
    isReady s c = true ↔
      (rowOf s c = "pending" ∨ rowOf s c = "claimed" ∨ rowOf s c = "unconfirmed") ∧
      ¬ (rowOf s c = "pending" ∧ c ∈ s.submits ∧ s.machineOnline = false) := by
  simp [isReady, isOpen_iff]
  grind

@[grind =] theorem wakesBrain_iff (s : State_) (c : String) :
    wakesBrain s c = true ↔ c ∈ s.submits ∨ c ∈ s.creates := by
  simp [wakesBrain]

theorem Inv.initial {SUBMITS CREATES READS STOPS LOSSES FLIPS} :
    Inv (initialState (SUBMITS := SUBMITS) (CREATES := CREATES) (READS := READS) STOPS LOSSES FLIPS) := by
  constructor <;> (try simp [initialState]) <;> grind [initialState]

theorem Inv.dispatch_pres {s : State_}
    (hsub : ∀ c ∈ s.submits, c ∈ s.rows)
    (hwork : ∀ c ∈ s.work, c ∈ s.submits ∧ c ∈ s.receipts)
    (hreq : ∀ c ∈ s.requests, c ∈ s.rows ∧ s.connected = true ∧ rowOf s c = "claimed")
    (hmsg : ∀ m ∈ s.messages, s.connected = true ∧
      (m.kind = "state" ∨ m.kind = "reply" ∧ m.cmd ∈ s.rows ∧
        m.cmd ∈ s.receipts ∧ rowOf s m.cmd = "claimed" ∧ m.cmd ∉ s.requests))
    (huniq : ∀ pre m suf, s.messages = pre ++ m :: suf → m.kind = "reply" →
      ∀ x ∈ suf, x.kind = "reply" → x.cmd ≠ m.cmd)
    (hcomm : ∀ c ∈ s.rows, rowOf s c = "committed" → c ∈ s.receipts)
    (hoff : s.connected = false → s.requests = Set.ofList [] ∧ s.messages = [] ∧
      ∀ c ∈ s.rows, rowOf s c ≠ "claimed")
    (htrack : ∀ c ∈ s.rows, rowOf s c = "claimed" →
      c ∈ s.requests ∨ ∃ m ∈ s.messages, m.kind = "reply" ∧ m.cmd = c)
    (hstate : s.connected = true → lastStateBusy s.hostBusy s.messages = decide (s.work ≠ Set.ofList []))
    (hbusy : ∀ c ∈ s.work, rowOf s c = "claimed" ∨ rowOf s c = "unconfirmed" ∨
      (s.hostBusy = true ∧ ∀ m ∈ s.messages, m.kind = "state" → m.busy = true))
    (hfence : ∀ pre m suf, s.messages = pre ++ m :: suf → m.kind = "reply" → m.cmd ∈ s.work →
      lastStateBusy s.hostBusy pre = true ∧ ∀ x ∈ suf, x.kind = "state" → x.busy = true) :
    Inv (dispatch s) := by
  by_cases hconn : s.connected = true
  · have hd : dispatch s =
        let claimed := Set.filter (Map.keys s.rows) fun c =>
          isReady s c && decide (Map.get s.rows c ≠ "claimed")
        { s with
          rows := Map.mapBy (Map.keys s.rows) fun c => if Set.mem c claimed = true then "claimed" else Map.get s.rows c,
          requests := Set.union s.requests claimed } := by
      simp [dispatch, hconn]
    rw [hd]
    dsimp only
    constructor <;> grind
  · have hcf : s.connected = false := by cases hc : s.connected <;> simp_all
    have hd : dispatch s = s := by simp [dispatch, hcf]
    rw [hd]
    exact ⟨hsub, hwork, hreq, hmsg, huniq, hcomm, hoff, fun hc => absurd hc (by simp [hcf]), htrack, hstate, hbusy, hfence⟩

theorem Inv.disconnect_pres {s : State_} (inv : Inv s) : Inv (disconnect s) := by
  obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
  constructor <;> (try simp [disconnect]) <;> grind [disconnect]

set_option maxHeartbeats 4000000 in
theorem reachable_inv : ∀ {FLIPS LOSSES STOPS CREATES READS SUBMITS}
    (th : Theory FLIPS LOSSES STOPS CREATES READS SUBMITS) s,
    (relationalTransitionSystem FLIPS LOSSES STOPS CREATES READS SUBMITS).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  cases h
  case Submit c hc hrow =>
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
    dsimp only; apply Inv.dispatch_pres <;> grind
  case Cancel c hc hrow =>
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
    constructor <;> grind
  case MachineOnline =>
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
    dsimp only; apply Inv.dispatch_pres <;> grind
  case MachineOffline =>
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := inv
    constructor <;> grind
  case Connect hnc hneeded =>
    obtain ⟨hsub, hwork, hreq, hmsg, huniq, hcomm, hoff, hready, htrack, hstate, hbusy, hfence⟩ := inv
    have hcf : s.s.connected = false := by cases hc : s.s.connected <;> simp_all
    obtain ⟨hreq0, hmsg0, hno_cl⟩ := hoff hcf
    dsimp only
    apply Inv.dispatch_pres
    · exact hsub
    · exact hwork
    · intro c hc; simp only [report] at hc; rw [hreq0] at hc; simp at hc
    · intro m hm
      simp only [report, hmsg0, _root_.List.nil_append, _root_.List.mem_singleton] at hm
      subst hm; exact ⟨rfl, Or.inl rfl⟩
    · intro pre m suf heq hmk
      simp only [report, hmsg0, _root_.List.nil_append] at heq
      have hmem : m ∈ [{ kind := "state", cmd := "", busy := decide (s.s.work ≠ Set.ofList []) }] := by
        rw [heq]; simp
      simp only [_root_.List.mem_singleton] at hmem
      rw [hmem] at hmk; simp at hmk
    · exact hcomm
    · intro h; simp [report] at h
    · intro c hc hcl; exact absurd hcl (hno_cl c hc)
    · intro _
      simp [report, hmsg0, lastStateBusy]
    · intro c hc
      simp only [report] at hc
      rcases hbusy c hc with h1 | h2 | ⟨hb, _⟩
      · exact Or.inl h1
      · exact Or.inr (Or.inl h2)
      · refine Or.inr (Or.inr ⟨hb, fun m hm _ => ?_⟩)
        simp only [report, hmsg0, _root_.List.nil_append, _root_.List.mem_singleton] at hm
        subst hm
        simp only [decide_eq_true_eq]
        intro hemp; rw [hemp] at hc; simp at hc
    · intro pre m suf heq hmk _
      simp only [report, hmsg0, _root_.List.nil_append] at heq
      have hmem : m ∈ [{ kind := "state", cmd := "", busy := decide (s.s.work ≠ Set.ofList []) }] := by
        rw [heq]; simp
      simp only [_root_.List.mem_singleton] at hmem
      rw [hmem] at hmk; simp at hmk
  case Stop =>
    have hd := Inv.disconnect_pres inv
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := hd
    constructor <;> grind
  case LoseConnection =>
    have hd := Inv.disconnect_pres inv
    obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ := hd
    constructor <;> grind
  case HostHandles c hc hmem =>
    obtain ⟨hsub, hwork, hreq, hmsg, huniq, hcomm, hoff, hready, htrack, hstate, hbusy, hfence⟩ := inv
    have ⟨hc_dom, hconn, hcl⟩ := hreq c hmem
    simp only [report]
    let work' := if Set.mem c s.s.submits = true ∧ (!Set.mem c s.s.receipts) = true
      then Set.union s.s.work (Set.ofList [c]) else s.s.work
    let stMsg : Message := { kind := "state", cmd := "", busy := decide (work' ≠ Set.ofList []) }
    let repMsg : Message := { kind := "reply", cmd := c, busy := false }
    have hmsgs : (s.s.messages ++ [stMsg]) ++ [repMsg] = s.s.messages ++ [stMsg, repMsg] := by
      simp [_root_.List.append_assoc]
    have hwork_eq : ∀ x, x ∈ work' → x ∈ s.s.work ∨ x = c := by grind
    have hwork_sub : ∀ x ∈ work', x ∈ s.s.submits ∧ x ∈ Set.union s.s.receipts (Set.ofList [c]) := by grind
    refine ⟨hsub, hwork_sub, ?_, ?_, ?_, ?_, ?_, hready, ?_, ?_, ?_, ?_⟩
    · intro x hx; have hx' : x ∈ s.s.requests := by grind
      exact hreq x hx'
    · intro m hm
      rw [hmsgs] at hm
      rcases _root_.List.mem_append.mp hm with hm | hm
      · obtain ⟨hc1, h1 | ⟨h1, h2, h3, h4, h5⟩⟩ := hmsg m hm
        · exact ⟨hc1, Or.inl h1⟩
        · exact ⟨hc1, Or.inr ⟨h1, h2, by grind, h4, by grind⟩⟩
      · simp only [_root_.List.mem_cons, _root_.List.not_mem_nil, or_false] at hm
        rcases hm with rfl | rfl
        · exact ⟨hconn, Or.inl rfl⟩
        · exact ⟨hconn, Or.inr ⟨rfl, hc_dom, by grind, hcl, by grind⟩⟩
    · intro pre m suf heq hmk x hx hxk
      rw [hmsgs] at heq
      rcases _root_.List.eq_nil_or_concat suf with rfl | ⟨suf1, last1, rfl⟩
      · simp at hx
      · rw [show s.s.messages ++ [stMsg, repMsg] = (s.s.messages ++ [stMsg]) ++ [repMsg] by simp,
            _root_.List.concat_eq_append,
            show pre ++ m :: (suf1 ++ [last1]) = (pre ++ m :: suf1) ++ [last1] by simp] at heq
        have ⟨h1_eq, hlast1_eq⟩ := _root_.List.append_inj' heq rfl
        have hlast1 : last1 = repMsg := by simpa using hlast1_eq.symm
        rcases _root_.List.eq_nil_or_concat suf1 with rfl | ⟨suf2, last2, rfl⟩
        · have ⟨_, hm_eq⟩ := _root_.List.append_inj' h1_eq rfl
          have hm' : m = stMsg := by simpa using hm_eq.symm
          rw [hm'] at hmk; simp [stMsg] at hmk
        · rw [_root_.List.concat_eq_append,
              show pre ++ m :: (suf2 ++ [last2]) = (pre ++ m :: suf2) ++ [last2] by simp] at h1_eq
          have ⟨h2_eq, hlast2_eq⟩ := _root_.List.append_inj' h1_eq rfl
          have hlast2 : last2 = stMsg := by simpa using hlast2_eq.symm
          have hm_in : m ∈ s.s.messages := by rw [h2_eq]; simp
          rcases _root_.List.mem_append.mp (by rwa [← _root_.List.concat_eq_append]) with hx | hx
          · rcases _root_.List.mem_append.mp (by rwa [← _root_.List.concat_eq_append]) with hx | hx
            · exact huniq pre m suf2 h2_eq hmk x hx hxk
            · simp only [_root_.List.mem_singleton] at hx; subst hx; rw [hlast2] at hxk; simp [stMsg] at hxk
          · simp only [_root_.List.mem_singleton] at hx; subst hx; rw [hlast1]
            simp only [repMsg]
            rcases (hmsg m hm_in).2 with hs | ⟨_, _, _, _, hnotreq⟩
            · rw [hs] at hmk; simp at hmk
            · intro hce; rw [← hce] at hnotreq; exact hnotreq hmem
    · intro x hx hcx; have := hcomm x hx hcx; grind
    · intro hcf; simp [hconn] at hcf
    · intro x hx hxcl
      by_cases hxc : x = c
      · subst hxc
        right
        refine ⟨repMsg, ?_, rfl, rfl⟩
        rw [hmsgs]; simp
      · rcases htrack x hx hxcl with h1 | ⟨m, hm, hmk, hmc⟩
        · left; grind
        · right
          refine ⟨m, ?_, hmk, hmc⟩
          rw [hmsgs]
          exact _root_.List.mem_append_left _ hm
    · intro _
      rw [lastStateBusy_reply, lastStateBusy_state]
    · intro x hx
      dsimp only at hx
      rcases hwork_eq x hx with hxs | rfl
      · rcases hbusy x hxs with h1 | h2 | ⟨hb, hall⟩
        · exact Or.inl h1
        · exact Or.inr (Or.inl h2)
        · refine Or.inr (Or.inr ⟨hb, fun m hm hmk => ?_⟩)
          dsimp only at hm
          rw [hmsgs] at hm
          rcases _root_.List.mem_append.mp hm with hm | hm
          · exact hall m hm hmk
          · simp only [_root_.List.mem_cons, _root_.List.not_mem_nil, or_false] at hm
            rcases hm with rfl | rfl
            · simp only [stMsg, decide_eq_true_eq]
              intro hemp; grind
            · simp [repMsg] at hmk
      · exact Or.inl hcl
    · intro pre m suf heq hmk hmw
      dsimp only at heq hmw
      rw [hmsgs] at heq
      rcases _root_.List.eq_nil_or_concat suf with rfl | ⟨suf1, last1, rfl⟩
      · rw [show s.s.messages ++ [stMsg, repMsg] = (s.s.messages ++ [stMsg]) ++ [repMsg] by simp] at heq
        have ⟨hpre_eq, hm_eq⟩ := _root_.List.append_inj' heq rfl
        have hm' : m = repMsg := by simpa using hm_eq.symm
        subst hm'
        refine ⟨?_, by simp⟩
        rw [← hpre_eq, lastStateBusy_state]
        simp only [decide_eq_true_eq]
        intro hemp; grind
      · rw [show s.s.messages ++ [stMsg, repMsg] = (s.s.messages ++ [stMsg]) ++ [repMsg] by simp,
            _root_.List.concat_eq_append,
            show pre ++ m :: (suf1 ++ [last1]) = (pre ++ m :: suf1) ++ [last1] by simp] at heq
        have ⟨h1_eq, hlast1_eq⟩ := _root_.List.append_inj' heq rfl
        have hlast1 : last1 = repMsg := by simpa using hlast1_eq.symm
        rcases _root_.List.eq_nil_or_concat suf1 with rfl | ⟨suf2, last2, rfl⟩
        · have ⟨_, hm_eq⟩ := _root_.List.append_inj' h1_eq rfl
          have hm' : m = stMsg := by simpa using hm_eq.symm
          rw [hm'] at hmk; simp [stMsg] at hmk
        · rw [_root_.List.concat_eq_append,
              show pre ++ m :: (suf2 ++ [last2]) = (pre ++ m :: suf2) ++ [last2] by simp] at h1_eq
          have ⟨h2_eq, hlast2_eq⟩ := _root_.List.append_inj' h1_eq rfl
          have hlast2 : last2 = stMsg := by simpa using hlast2_eq.symm
          have hmw_old : m.cmd ∈ s.s.work := by
            rcases hwork_eq m.cmd hmw with hold | heqc
            · exact hold
            · have hm_in : m ∈ s.s.messages := by rw [h2_eq]; simp
              have hrc : m.cmd ∈ s.s.receipts := by
                rcases (hmsg m hm_in).2 with hs | ⟨_, _, hrc, _, _⟩
                · rw [hs] at hmk; simp at hmk
                · exact hrc
              rw [heqc] at hrc
              have hrc_b : Set.mem c s.s.receipts = true := by simpa using hrc
              simp only [hrc_b, Bool.not_true, Bool.false_eq_true, and_false, ite_false] at hmw
              exact hmw
          obtain ⟨hb1, hall1⟩ := hfence pre m suf2 h2_eq hmk hmw_old
          refine ⟨hb1, fun x hx hxk => ?_⟩
          rcases _root_.List.mem_append.mp (by rwa [← _root_.List.concat_eq_append]) with hx | hx
          · rcases _root_.List.mem_append.mp (by rwa [← _root_.List.concat_eq_append]) with hx | hx
            · exact hall1 x hx hxk
            · simp only [_root_.List.mem_singleton] at hx; subst hx; rw [hlast2]
              simp only [stMsg, decide_eq_true_eq]
              intro hemp; grind
          · simp only [_root_.List.mem_singleton] at hx; subst hx; rw [hlast1] at hxk; simp [repMsg] at hxk
  case Finish c hc hup hw =>
    obtain ⟨hsub, hwork, hreq, hmsg, huniq, hcomm, hoff, hready, htrack, hstate, hbusy, hfence⟩ := inv
    cases hconn : s.s.connected with
    | true =>
      simp only [ite_true, report]
      let work' := Set.exclude s.s.work (Set.ofList [c])
      let stMsg : Message := { kind := "state", cmd := "", busy := decide (work' ≠ Set.ofList []) }
      refine ⟨hsub, fun x hx => hwork x (by grind), ?_, ?_, ?_, hcomm, ?_, ?_, ?_, ?_, ?_, ?_⟩
      · intro x hx
        have ⟨h1, _, h3⟩ := hreq x hx
        exact ⟨h1, rfl, h3⟩
      · intro m hm
        rcases _root_.List.mem_append.mp hm with hm | hm
        · exact ⟨rfl, (hmsg m hm).2⟩
        · simp only [_root_.List.mem_singleton] at hm; subst hm; exact ⟨rfl, Or.inl rfl⟩
      · intro pre m suf heq hmk x hx hxk
        rcases _root_.List.eq_nil_or_concat suf with rfl | ⟨suf', last, rfl⟩
        · simp at hx
        · rw [_root_.List.concat_eq_append, show pre ++ m :: (suf' ++ [last]) = (pre ++ m :: suf') ++ [last] by simp] at heq
          have ⟨hpre_eq, hlast_eq⟩ := _root_.List.append_inj' heq rfl
          have hlast : last = stMsg := by simpa [stMsg, work'] using hlast_eq.symm
          rcases _root_.List.mem_append.mp (by rwa [← _root_.List.concat_eq_append]) with hx | hx
          · exact huniq pre m suf' hpre_eq hmk x hx hxk
          · simp only [_root_.List.mem_singleton] at hx; subst hx; rw [hlast] at hxk; simp [stMsg] at hxk
      · intro hcf; simp at hcf
      · intro _ x hx hxr
        exact hready hconn x hx (by simpa [isReady_iff] using hxr)
      · intro x hx hcl
        rcases htrack x hx hcl with h1 | ⟨m, hm, hmk, hmc⟩
        · exact Or.inl h1
        · exact Or.inr ⟨m, _root_.List.mem_append_left _ hm, hmk, hmc⟩
      · intro _; exact lastStateBusy_state s.s.hostBusy s.s.messages _
      · intro x hx
        dsimp only at hx
        rcases hbusy x (by grind) with h1 | h2 | ⟨hb, hall⟩
        · exact Or.inl h1
        · exact Or.inr (Or.inl h2)
        · refine Or.inr (Or.inr ⟨hb, fun m hm hmk => ?_⟩)
          dsimp only at hm
          rcases _root_.List.mem_append.mp hm with hm | hm
          · exact hall m hm hmk
          · simp only [_root_.List.mem_singleton] at hm; subst hm
            simp only [decide_eq_true_eq]
            intro hemp; grind
      · intro pre m suf heq hmk hmw
        dsimp only at heq hmw
        rcases _root_.List.eq_nil_or_concat suf with rfl | ⟨suf', last, rfl⟩
        · have hne : m ≠ stMsg := by intro h; rw [h] at hmk; simp [stMsg] at hmk
          have := _root_.List.append_inj_right' heq rfl
          exact absurd (by simpa [stMsg, work'] using this.symm) hne
        · rw [_root_.List.concat_eq_append, show pre ++ m :: (suf' ++ [last]) = (pre ++ m :: suf') ++ [last] by simp] at heq
          have ⟨hpre_eq, hlast_eq⟩ := _root_.List.append_inj' heq rfl
          have hlast : last = stMsg := by simpa [stMsg, work'] using hlast_eq.symm
          obtain ⟨h1, h2⟩ := hfence pre m suf' hpre_eq hmk (by grind)
          refine ⟨h1, fun x hx hxk => ?_⟩
          rcases _root_.List.mem_append.mp (by rwa [← _root_.List.concat_eq_append]) with hx | hx
          · exact h2 x hx hxk
          · simp only [_root_.List.mem_singleton] at hx; subst hx; rw [hlast]
            simp only [stMsg, decide_eq_true_eq]
            intro hemp; grind
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      refine ⟨hsub, fun x hx => hwork x (by grind), ?_, ?_, huniq, hcomm, ?_,
        fun hc' => by simp at hc', htrack, fun hc' => by simp at hc',
        fun x hx => hbusy x (by grind), fun pre m suf heq hmk hmw => hfence pre m suf heq hmk (by grind)⟩
      · intro x hx; have := (hreq x hx).2.1; simp [hconn] at this
      · intro m hm; have := (hmsg m hm).1; simp [hconn] at this
      · intro _; exact hoff hconn
  case GatewayReceives hlen =>
    obtain ⟨hsub, hwork, hreq, hmsg, huniq, hcomm, hoff, hready, htrack, hstate, hbusy, hfence⟩ := inv
    cases hml : s.s.messages with
    | nil => simp [hml, Quint.List.length] at hlen
    | cons head rest =>
      have hhead_msg : head ∈ s.s.messages := by rw [hml]; simp
      have hconn : s.s.connected = true := (hmsg head hhead_msg).1
      by_cases hk : head.kind = "state"
      · simp only [Quint.List.head, Quint.List.tail, _root_.List.headD_cons, _root_.List.tail_cons, hk, ite_true]
        refine ⟨hsub, hwork, hreq, fun m hm => hmsg m (by rw [hml]; simp [hm]),
          fun pre m suf heq hmk x hx hxk => huniq (head :: pre) m suf (by dsimp only at heq; rw [hml, heq]; rfl) hmk x hx hxk,
          hcomm, fun h => by simp [hconn] at h, hready, ?_, ?_, ?_, ?_⟩
        · intro c hc hcl
          rcases htrack c hc hcl with h1 | ⟨m, hm, hmk, hmc⟩
          · exact Or.inl h1
          · rw [hml] at hm
            rcases _root_.List.mem_cons.mp hm with rfl | hm'
            · rw [hk] at hmk; simp at hmk
            · exact Or.inr ⟨m, hm', hmk, hmc⟩
        · intro _
          have := hstate hconn
          rw [hml] at this
          simpa [lastStateBusy, hk] using this
        · intro c hc
          rcases hbusy c hc with h1 | h2 | ⟨_, hall⟩
          · exact Or.inl h1
          · exact Or.inr (Or.inl h2)
          · refine Or.inr (Or.inr ⟨hall head hhead_msg hk, fun m hm hmk => hall m (by rw [hml]; simp [hm]) hmk⟩)
        · intro pre m suf heq hmk hmw
          dsimp only at heq hmw
          have hfull : s.s.messages = (head :: pre) ++ m :: suf := by rw [hml, heq]; rfl
          obtain ⟨hb1, hall1⟩ := hfence (head :: pre) m suf hfull hmk hmw
          exact ⟨by simpa [lastStateBusy, hk] using hb1, hall1⟩
      · have hrep : head.kind = "reply" ∧ head.cmd ∈ s.s.rows ∧
            head.cmd ∈ s.s.receipts ∧ rowOf s.s head.cmd = "claimed" ∧ head.cmd ∉ s.s.requests := by
          rcases (hmsg head hhead_msg).2 with hs | hr
          · exact absurd hs hk
          · exact hr
        simp only [Quint.List.head, Quint.List.tail, _root_.List.headD_cons, _root_.List.tail_cons, hk, ite_false]
        refine ⟨?_, hwork, ?_, ?_,
          fun pre m suf heq hmk x hx hxk => huniq (head :: pre) m suf (by dsimp only at heq; rw [hml, heq]; rfl) hmk x hx hxk,
          ?_, fun h => by simp [hconn] at h, ?_, ?_, ?_, ?_, ?_⟩
        · intro c hc; grind
        · intro c hc
          have ⟨h1, h2, h3⟩ := hreq c hc
          have hce : c ≠ head.cmd := fun e => hrep.2.2.2.2 (e ▸ hc)
          exact ⟨by grind, h2, by grind⟩
        · intro m hm
          obtain ⟨hc1, h1 | ⟨hmk, hcmd, hrc, hcl, hnr⟩⟩ := hmsg m (by rw [hml]; simp [hm])
          · exact ⟨hc1, Or.inl h1⟩
          · have hne : m.cmd ≠ head.cmd := huniq [] head rest hml hrep.1 m hm hmk
            exact ⟨hc1, Or.inr ⟨hmk, by grind, hrc, by grind, hnr⟩⟩
        · intro c hc hcl
          by_cases hce : c = head.cmd
          · subst hce; exact hrep.2.2.1
          · exact hcomm c (by grind) (by grind)
        · intro _ c hc hcr
          by_cases hce : c = head.cmd
          · subst hce; grind
          · have hc' : c ∈ s.s.rows := by grind
            have hcr' : isReady s.s c = true := by grind
            have := hready hconn c hc' hcr'
            grind
        · intro c hc hcl
          by_cases hce : c = head.cmd
          · subst hce; grind
          · have hc' : c ∈ s.s.rows := by grind
            have hcl' : rowOf s.s c = "claimed" := by grind
            rcases htrack c hc' hcl' with h1 | ⟨m, hm, hmk, hmc⟩
            · exact Or.inl h1
            · rw [hml] at hm
              rcases _root_.List.mem_cons.mp hm with rfl | hm'
              · exact absurd hmc.symm hce
              · exact Or.inr ⟨m, hm', hmk, hmc⟩
        · intro _
          have := hstate hconn
          rw [hml] at this
          simpa [lastStateBusy, hk] using this
        · intro c hc
          by_cases hce : c = head.cmd
          · subst hce
            have hfull : s.s.messages = [] ++ head :: rest := by rw [hml]; rfl
            obtain ⟨hb1, hall1⟩ := hfence [] head rest hfull hrep.1 hc
            exact Or.inr (Or.inr ⟨hb1, hall1⟩)
          · rcases hbusy c hc with h1 | h2 | ⟨hb, hall⟩
            · exact Or.inl (by grind)
            · exact Or.inr (Or.inl (by grind))
            · exact Or.inr (Or.inr ⟨hb, fun m hm hmk => hall m (by rw [hml]; simp [hm]) hmk⟩)
        · intro pre m suf heq hmk hmw
          dsimp only at heq hmw
          have hfull : s.s.messages = (head :: pre) ++ m :: suf := by rw [hml, heq]; rfl
          obtain ⟨hb1, hall1⟩ := hfence (head :: pre) m suf hfull hmk hmw
          exact ⟨by simpa [lastStateBusy, hk] using hb1, hall1⟩

theorem workKeepsBrainNeeded_holds : holds% workKeepsBrainNeeded := by
  intro _ _ _ _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : s.s.work ≠ Set.ofList [] → needed s.s = true := by
    intro hne
    have hex : ∃ c, c ∈ s.s.work := by
      by_contra hall
      apply hne
      apply Std.ExtTreeSet.ext_get?
      intro k
      have hk : k ∉ s.s.work := fun hk => hall ⟨k, hk⟩
      have hnone : s.s.work.get? k = none := by
        cases hg : s.s.work.get? k with
        | none => rfl
        | some v =>
          have : k ∈ s.s.work := Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])
          exact absurd this hk
      rw [hnone]
      symm
      cases hg : (Set.ofList ([] : _root_.List String)).get? k with
      | none => rfl
      | some v =>
        have : k ∈ Set.ofList ([] : _root_.List String) := Std.ExtTreeSet.mem_iff_isSome_get?.mpr (by simp [hg])
        simp at this
    obtain ⟨c, hc⟩ := hex
    have hsub := (inv.work_sub c hc).1
    have hdom := inv.sub_dom c hsub
    simp only [needed, Bool.or_eq_true, Set.exists_eq_true, Bool.and_eq_true]
    rcases inv.work_busy_or_inflight c hc with h1 | h2 | ⟨hb, _⟩
    · right; exact ⟨c, by simpa using hdom, by simp [wakesBrain, hsub], by simp [isReady_iff, h1]⟩
    · right; exact ⟨c, by simpa using hdom, by simp [wakesBrain, hsub], by simp [isReady_iff, h2]⟩
    · left; exact hb
  simp [workKeepsBrainNeeded]
  exact hgoal

theorem quietBrainMaySleep_holds : holds% quietBrainMaySleep := by
  intro _ _ _ _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : s.s.connected = true → s.s.requests = Set.ofList [] → Quint.List.length s.s.messages = 0 →
      s.s.work = Set.ofList [] → needed s.s = false := by
    intro hconn hreq hlen hwork
    have hnil : s.s.messages = [] := by
      cases hml : s.s.messages with
      | nil => rfl
      | cons _ _ => rw [hml] at hlen; simp [Quint.List.length] at hlen; omega
    have hbusy : s.s.hostBusy = false := by
      have := inv.state_matches_work hconn
      rw [hnil, hwork] at this
      simpa [lastStateBusy] using this
    have hno_ready : ∀ c ∈ s.s.rows, isReady s.s c = false := by
      intro c hc
      by_contra hr
      have hrt : isReady s.s c = true := by cases h' : isReady s.s c <;> simp_all
      have hcl := inv.ready_claimed hconn c hc hrt
      rcases inv.claimed_tracked c hc hcl with h1 | ⟨m, hm, _, _⟩
      · rw [hreq] at h1; simp at h1
      · rw [hnil] at hm; simp at hm
    simp only [needed, hbusy, Bool.false_or]
    refine Bool.eq_false_iff.mpr fun hx => ?_
    simp only [Set.exists_eq_true, Bool.and_eq_true] at hx
    obtain ⟨c, hc, _, hrt⟩ := hx
    have := hno_ready c (by simpa using hc)
    simp [this] at hrt
  simp [quietBrainMaySleep]
  intro hconn hreq hlen hwork
  exact hgoal hconn hreq hlen hwork

theorem readyIsDispatched_holds : holds% readyIsDispatched := by
  intro _ _ _ _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ c, s.s.connected = true → c ∈ s.s.rows → isReady s.s c = true → rowOf s.s c = "claimed" :=
    fun c hconn hc hready => inv.ready_claimed hconn c hc hready
  simp [readyIsDispatched]
  exact hgoal

theorem committedIsTrue_holds : holds% committedIsTrue := by
  intro _ _ _ _ _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ c ∈ s.s.rows, rowOf s.s c = "committed" → c ∈ s.s.receipts :=
    inv.committed_rcpt
  simp [committedIsTrue]
  exact hgoal
