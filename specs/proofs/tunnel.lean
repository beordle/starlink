import Quint

/-! `specs/tunnel.qnt` 的五条安全性质对任意 `STREAMS`、任意 `MAX_TUNNELS`、任意多步都成立。

归纳不变量核心：
1. 任何 `detached = true` 的流，只可能处于 `"upgraded"` 或 `("closed" ∧ socketDestroyed = true)`；
   因此所有失败/超时/断线/解绑路径在 `closeStreamWithError` 中绝不会向已分离的 HTTP `res` 写入错误响应（S6）。
2. `idleArmed = true` 当且仅当隧道就绪且无任何活跃流或等待者，因此 `IdleReap` 绝不会切断活跃流。
3. 所有 `"waiting"` 流只在 `tunnel = "dialing"` 时存在，所有 `"open_http"/"upgraded"` 流只在 `tunnel = "ready"`
   且 `tunnelId = s.tunnelId` 时存在；`poolClosed = true` 后隧道为空且无任何占用流。 -/

quint_module "../tunnel.qnt" (main := tunnelProtocol)
  (invariants := [
    neverWritesDetachedRes,
    idleNeverCutsActiveStream,
    teardownClosesAllStreams,
    detachedClosedDestroysSocket,
    activeStreamsMatchReadyTunnel
  ])

#gen_steps

open Quint

abbrev streamOf (s : State_) (r : String) : StreamState := Map.get s.streams r

structure Inv (s : State_) : Prop where
  wrote_false : s.wroteDetachedRes = false
  idle_cut_false : s.idleCutActiveStream = false
  tunnel_valid : s.tunnel = "none" ∨ s.tunnel = "dialing" ∨ s.tunnel = "ready"
  idle_armed_valid : s.idleArmed = true →
    s.tunnel = "ready" ∧
    (∀ r ∈ s.streams, isLivePhase (streamOf s r).phase = false) ∧
    (∀ r ∈ s.streams, (streamOf s r).phase ≠ "waiting")
  pool_closed_clean : s.poolClosed = true →
    s.tunnel = "none" ∧ ∀ r ∈ s.streams, isOccupiedPhase (streamOf s r).phase = false
  detached_implies : ∀ r ∈ s.streams,
    (streamOf s r).detached = true →
      (streamOf s r).phase = "upgraded" ∨
      ((streamOf s r).phase = "closed" ∧ (streamOf s r).socketDestroyed = true)
  live_matches_tunnel : ∀ r ∈ s.streams,
    isLivePhase (streamOf s r).phase = true →
      s.tunnel = "ready" ∧ (streamOf s r).tunnelId = s.tunnelId
  waiting_implies_dialing : ∀ r ∈ s.streams,
    (streamOf s r).phase = "waiting" → s.tunnel = "dialing"

theorem isLive_iff (p : String) : isLivePhase p = true ↔ p = "open_http" ∨ p = "upgraded" := by
  simp [isLivePhase]

theorem isOccupied_iff (p : String) :
    isOccupiedPhase p = true ↔ p = "waiting" ∨ p = "open_http" ∨ p = "upgraded" := by
  simp [isOccupiedPhase]

theorem Inv.initial {streamIds} : Inv (initialState streamIds) := by
  constructor <;> grind [initialState, IDLE_STREAM, isLivePhase, isOccupiedPhase]

theorem Inv.settleUnused_preserves {s : State_} (inv : Inv s) : Inv (settleUnused s) := by
  unfold settleUnused
  split
  · exact inv
  · next hnw =>
    have hnw' : waitingStreams s = Set.ofList [] := by simpa using hnw
    have hnowait : ∀ r ∈ s.streams, (streamOf s r).phase ≠ "waiting" := by
      intro r hr hw
      have hmem : r ∈ waitingStreams s := by simp [waitingStreams, hr, hw]
      rw [hnw'] at hmem
      simp at hmem
    split
    · next hdial =>
      have hdial' : s.tunnel = "dialing" := by simpa using hdial
      dsimp only
      refine {
        wrote_false := inv.wrote_false
        idle_cut_false := inv.idle_cut_false
        tunnel_valid := Or.inl rfl
        idle_armed_valid := by intro h; cases h
        pool_closed_clean := fun hc => ⟨rfl, (inv.pool_closed_clean hc).2⟩
        detached_implies := inv.detached_implies
        live_matches_tunnel := fun r hr hlive => by
          have h1 := (inv.live_matches_tunnel r hr hlive).1
          rw [hdial'] at h1; exact absurd h1 (by decide)
        waiting_implies_dialing := fun r hr hw => absurd hw (hnowait r hr)
      }
    · next _ =>
      split
      · next hready_empty =>
        have hready : s.tunnel = "ready" := by
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hready_empty
          exact hready_empty.1
        have hempty : activeStreamsOn s s.tunnelId = Set.ofList [] := by
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hready_empty
          exact hready_empty.2
        have hnolive : ∀ r ∈ s.streams, isLivePhase (streamOf s r).phase = false := by
          intro r hr
          cases hl : isLivePhase (streamOf s r).phase
          · rfl
          · exfalso
            have htid := (inv.live_matches_tunnel r hr hl).2
            have hmem : r ∈ activeStreamsOn s s.tunnelId := by
              simp [activeStreamsOn, hr, hl, htid]
            rw [hempty] at hmem
            simp at hmem
        dsimp only
        refine {
          wrote_false := inv.wrote_false
          idle_cut_false := inv.idle_cut_false
          tunnel_valid := inv.tunnel_valid
          idle_armed_valid := fun _ => ⟨hready, hnolive, hnowait⟩
          pool_closed_clean := inv.pool_closed_clean
          detached_implies := inv.detached_implies
          live_matches_tunnel := inv.live_matches_tunnel
          waiting_implies_dialing := inv.waiting_implies_dialing
        }
      · exact inv

theorem closeStreamWithError_safe {st : StreamState}
    (hocc : isOccupiedPhase st.phase = true)
    (hdet : st.detached = true → st.phase = "upgraded" ∨ (st.phase = "closed" ∧ st.socketDestroyed = true)) :
    (closeStreamWithError st).wroteDetached = false ∧
    (closeStreamWithError st).stream.phase = "closed" ∧
    ((closeStreamWithError st).stream.detached = true → (closeStreamWithError st).stream.socketDestroyed = true) := by
  unfold closeStreamWithError
  by_cases hup : st.phase = "upgraded"
  · simp [hup]
  · simp only [hup, decide_false, Bool.false_eq_true, ↓reduceIte]
    have hndet : st.detached = false := by
      cases hd : st.detached
      · rfl
      · rcases hdet hd with h1 | ⟨h2, _⟩
        · exact absurd h1 hup
        · rw [isOccupied_iff] at hocc; rw [h2] at hocc; grind
    simp [hndet]

theorem set_eq_empty_of_forall {A : Set String} (h : ∀ r, r ∉ A) : A = Set.ofList [] := by
  apply Std.ExtTreeSet.ext_mem
  intro r
  simp [h r]

theorem reachable_inv : ∀ {STREAMS MAX_TUNNELS} (th : Theory STREAMS MAX_TUNNELS) s,
    (relationalTransitionSystem STREAMS MAX_TUNNELS).reachable th s → Inv s.s := by
  refine reachable_induction (fun _ s => Inv s.s) (fun _ _ _ h => ?_) (fun _ s _ _ inv h => ?_)
  · cases h; exact Inv.initial
  · cases h with
    | RequestStart_0 =>
      dsimp only
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [isLivePhase, isOccupiedPhase]
    | RequestStart_1 =>
      dsimp only
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [isLivePhase, isOccupiedPhase]
    | RequestStart_2 =>
      dsimp only
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [isLivePhase, isOccupiedPhase]
    | DialSucceed hopen hdial =>
      dsimp only
      apply Inv.settleUnused_preserves
      refine {
        wrote_false := inv.wrote_false
        idle_cut_false := inv.idle_cut_false
        tunnel_valid := Or.inr (Or.inr rfl)
        idle_armed_valid := by intro h; cases h
        pool_closed_clean := fun hc => absurd hc (by simp [hopen])
        detached_implies := fun r hr hdet => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hdet ⊢
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hdet ⊢
          by_cases hw : (Map.get s.s.streams r).phase = "waiting"
          · simp only [hw, ↓reduceIte] at hdet ⊢
            rcases inv.detached_implies r hr0 hdet with h1 | ⟨h2, _⟩
            · rw [hw] at h1; exact absurd h1 (by decide)
            · rw [hw] at h2; exact absurd h2 (by decide)
          · simp only [hw, decide_false, ↓reduceIte] at hdet ⊢
            exact inv.detached_implies r hr0 hdet
        live_matches_tunnel := fun r hr hlive => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hlive ⊢
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hlive ⊢
          by_cases hw : (Map.get s.s.streams r).phase = "waiting"
          · simp [hw]
          · simp only [hw, decide_false, ↓reduceIte] at hlive ⊢
            have h1 := (inv.live_matches_tunnel r hr0 hlive).1
            rw [hdial] at h1; exact absurd h1 (by decide)
        waiting_implies_dialing := fun r hr hw => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hw
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hw
          split at hw
          · simp at hw
          · next hnw => exact absurd hw (by simpa using hnw)
      }
    | DialFail hdial =>
      dsimp only
      have hbad : (Set.exists (Map.keys s.s.streams) fun r =>
          decide ((Map.get s.s.streams r).phase = "waiting") &&
            (closeStreamWithError (Map.get s.s.streams r)).wroteDetached) = false := by
        cases h : Set.exists (Map.keys s.s.streams) fun r =>
            decide ((Map.get s.s.streams r).phase = "waiting") &&
              (closeStreamWithError (Map.get s.s.streams r)).wroteDetached
        · rfl
        · exfalso
          rw [Set.exists_eq_true] at h
          obtain ⟨r, hr, hcond⟩ := h
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hcond
          have hr0 : r ∈ s.s.streams := by simpa using hr
          have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
            rw [isOccupied_iff]; exact Or.inl hcond.1
          have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
          rw [hsafe.1] at hcond; cases hcond.2
      refine {
        wrote_false := by simp [inv.wrote_false, hbad]
        idle_cut_false := inv.idle_cut_false
        tunnel_valid := Or.inl rfl
        idle_armed_valid := by intro h; cases h
        pool_closed_clean := fun hc => absurd (inv.pool_closed_clean hc).1 (by rw [hdial]; decide)
        detached_implies := fun r hr hdet => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hdet ⊢
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hdet ⊢
          by_cases hw : (Map.get s.s.streams r).phase = "waiting"
          · simp only [hw, decide_true, ↓reduceIte] at hdet ⊢
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isOccupied_iff]; exact Or.inl hw
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            exact Or.inr ⟨hsafe.2.1, hsafe.2.2 hdet⟩
          · simp only [hw, decide_false, Bool.false_eq_true, ↓reduceIte] at hdet ⊢
            exact inv.detached_implies r hr0 hdet
        live_matches_tunnel := fun r hr hlive => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hlive
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hlive
          split at hlive
          · next hw =>
            have hw' : (streamOf s.s r).phase = "waiting" := by simpa using hw
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isOccupied_iff]; exact Or.inl hw'
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1] at hlive; simp [isLivePhase] at hlive
          · have h1 := (inv.live_matches_tunnel r hr0 hlive).1
            rw [hdial] at h1; exact absurd h1 (by decide)
        waiting_implies_dialing := fun r hr hw => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hw
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hw
          split at hw
          · next hw0 =>
            have hw' : (streamOf s.s r).phase = "waiting" := by simpa using hw0
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isOccupied_iff]; exact Or.inl hw'
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1] at hw; exact absurd hw (by decide)
          · next hnw => exact absurd hw (by simpa using hnw)
      }
    | Upgrade101 =>
      dsimp only
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [isLivePhase, isOccupiedPhase]
    | StreamComplete =>
      dsimp only
      apply Inv.settleUnused_preserves
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [closeStreamSilently, isLivePhase, isOccupiedPhase]
    | StreamMaxLifetime r hr hlive =>
      dsimp only
      apply Inv.settleUnused_preserves
      have hr0 : r ∈ s.s.streams := by simpa using hr
      have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
        rw [isLive_iff] at hlive; rw [isOccupied_iff]; grind
      have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [isLivePhase, isOccupiedPhase]
    | CallerDisconnect =>
      dsimp only
      apply Inv.settleUnused_preserves
      obtain ⟨_, _, _, _, _, _, _, _⟩ := inv
      constructor <;> grind [closeStreamSilently, isLivePhase, isOccupiedPhase]
    | IdleReap hready harmed =>
      dsimp only
      have hnolive := (inv.idle_armed_valid harmed).2.1
      have hnowait := (inv.idle_armed_valid harmed).2.2
      have hempty : activeStreamsOn s.s s.s.tunnelId = Set.ofList [] := by
        apply set_eq_empty_of_forall
        intro r hmem
        simp only [activeStreamsOn, Set.mem_filter, Map.mem_keys, Bool.and_eq_true,
          decide_eq_true_eq] at hmem
        rw [hnolive r hmem.1] at hmem; cases hmem.2.1
      refine {
        wrote_false := inv.wrote_false
        idle_cut_false := by simp [inv.idle_cut_false, hempty]
        tunnel_valid := Or.inl rfl
        idle_armed_valid := by intro h; cases h
        pool_closed_clean := fun hc => ⟨rfl, (inv.pool_closed_clean hc).2⟩
        detached_implies := inv.detached_implies
        live_matches_tunnel := fun r hr hlive => by
          rw [hnolive r hr] at hlive; cases hlive
        waiting_implies_dialing := fun r hr hw => absurd hw (hnowait r hr)
      }
    | TunnelBroken hready =>
      dsimp only
      have hbad : (Set.exists (Map.keys s.s.streams) fun r =>
          isLivePhase (Map.get s.s.streams r).phase &&
            (closeStreamWithError (Map.get s.s.streams r)).wroteDetached) = false := by
        cases h : Set.exists (Map.keys s.s.streams) fun r =>
            isLivePhase (Map.get s.s.streams r).phase &&
              (closeStreamWithError (Map.get s.s.streams r)).wroteDetached
        · rfl
        · exfalso
          rw [Set.exists_eq_true] at h
          obtain ⟨r, hr, hcond⟩ := h
          simp only [Bool.and_eq_true] at hcond
          have hr0 : r ∈ s.s.streams := by simpa using hr
          have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
            rw [isLive_iff] at hcond; rw [isOccupied_iff]; grind
          have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
          rw [hsafe.1] at hcond; cases hcond.2
      refine {
        wrote_false := by simp [inv.wrote_false, hbad]
        idle_cut_false := inv.idle_cut_false
        tunnel_valid := Or.inl rfl
        idle_armed_valid := by intro h; cases h
        pool_closed_clean := fun hc => absurd (inv.pool_closed_clean hc).1 (by rw [hready]; decide)
        detached_implies := fun r hr hdet => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hdet ⊢
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hdet ⊢
          by_cases hl : isLivePhase (Map.get s.s.streams r).phase = true
          · simp only [hl, ↓reduceIte] at hdet ⊢
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isLive_iff] at hl; rw [isOccupied_iff]; grind
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            exact Or.inr ⟨hsafe.2.1, hsafe.2.2 hdet⟩
          · simp only [hl, ↓reduceIte] at hdet ⊢
            exact inv.detached_implies r hr0 hdet
        live_matches_tunnel := fun r hr hlive => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hlive
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hlive
          split at hlive
          · next hl =>
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isLive_iff] at hl; rw [isOccupied_iff]; grind
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1] at hlive; simp [isLivePhase] at hlive
          · next hnl => exact absurd hlive hnl
        waiting_implies_dialing := fun r hr hw => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hw
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hw
          split at hw
          · next hl =>
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isLive_iff] at hl; rw [isOccupied_iff]; grind
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1] at hw; exact absurd hw (by decide)
          · have h1 := inv.waiting_implies_dialing r hr0 hw
            rw [hready] at h1; exact absurd h1 (by decide)
      }
    | UnbindOrShutdown hopen =>
      dsimp only
      have hbad : (Set.exists (Map.keys s.s.streams) fun r =>
          isOccupiedPhase (Map.get s.s.streams r).phase &&
            (closeStreamWithError (Map.get s.s.streams r)).wroteDetached) = false := by
        cases h : Set.exists (Map.keys s.s.streams) fun r =>
            isOccupiedPhase (Map.get s.s.streams r).phase &&
              (closeStreamWithError (Map.get s.s.streams r)).wroteDetached
        · rfl
        · exfalso
          rw [Set.exists_eq_true] at h
          obtain ⟨r, hr, hcond⟩ := h
          simp only [Bool.and_eq_true] at hcond
          have hr0 : r ∈ s.s.streams := by simpa using hr
          have hsafe := closeStreamWithError_safe hcond.1 (inv.detached_implies r hr0)
          rw [hsafe.1] at hcond; cases hcond.2
      refine {
        wrote_false := by simp [inv.wrote_false, hbad]
        idle_cut_false := inv.idle_cut_false
        tunnel_valid := Or.inl rfl
        idle_armed_valid := by intro h; cases h
        pool_closed_clean := fun _ => ⟨rfl, fun r hr => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf]
          simp only [Map.get_mapBy, Map.mem_keys, hr0]
          split
          · next hocc =>
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1]; simp [isOccupiedPhase]
          · next hnocc =>
            cases h : isOccupiedPhase (streamOf s.s r).phase
            · rfl
            · exact absurd h hnocc⟩
        detached_implies := fun r hr hdet => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hdet ⊢
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hdet ⊢
          by_cases hocc : isOccupiedPhase (Map.get s.s.streams r).phase = true
          · simp only [hocc, ↓reduceIte] at hdet ⊢
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            exact Or.inr ⟨hsafe.2.1, hsafe.2.2 hdet⟩
          · simp only [hocc, ↓reduceIte] at hdet ⊢
            exact inv.detached_implies r hr0 hdet
        live_matches_tunnel := fun r hr hlive => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hlive
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hlive
          split at hlive
          · next hocc =>
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1] at hlive; simp [isLivePhase] at hlive
          · next hnocc =>
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isLive_iff] at hlive; rw [isOccupied_iff]; grind
            exact absurd hocc hnocc
        waiting_implies_dialing := fun r hr hw => by
          have hr0 : r ∈ s.s.streams := by simpa using hr
          dsimp [streamOf] at hw
          simp only [Map.get_mapBy, Map.mem_keys, hr0] at hw
          split at hw
          · next hocc =>
            have hsafe := closeStreamWithError_safe hocc (inv.detached_implies r hr0)
            rw [hsafe.2.1] at hw; exact absurd hw (by decide)
          · next hnocc =>
            have hocc : isOccupiedPhase (streamOf s.s r).phase = true := by
              rw [isOccupied_iff]; exact Or.inl hw
            exact absurd hocc hnocc
      }

theorem neverWritesDetachedRes_holds : holds% neverWritesDetachedRes := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : s.s.wroteDetachedRes = false := inv.wrote_false
  simp [neverWritesDetachedRes]; exact hgoal

theorem idleNeverCutsActiveStream_holds : holds% idleNeverCutsActiveStream := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : s.s.idleCutActiveStream = false ∧
      (s.s.idleArmed = true →
        (s.s.tunnel = "ready" ∧ activeStreamsOn s.s s.s.tunnelId = Set.ofList []) ∧
        waitingStreams s.s = Set.ofList []) := by
    refine ⟨inv.idle_cut_false, fun ha => ?_⟩
    obtain ⟨hready, hnolive, hnowait⟩ := inv.idle_armed_valid ha
    refine ⟨⟨hready, ?_⟩, ?_⟩
    · apply set_eq_empty_of_forall; intro r hmem
      simp only [activeStreamsOn, Set.mem_filter, Map.mem_keys, Bool.and_eq_true,
        decide_eq_true_eq] at hmem
      rw [hnolive r hmem.1] at hmem; cases hmem.2.1
    · apply set_eq_empty_of_forall; intro r hmem
      simp only [waitingStreams, Set.mem_filter, Map.mem_keys, decide_eq_true_eq] at hmem
      exact hnowait r hmem.1 hmem.2
  simp [idleNeverCutsActiveStream]; exact hgoal

theorem teardownClosesAllStreams_holds : holds% teardownClosesAllStreams := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : s.s.poolClosed = true →
      s.s.tunnel = "none" ∧ ∀ r ∈ s.s.streams, isOccupiedPhase (streamOf s.s r).phase = false :=
    inv.pool_closed_clean
  simp [teardownClosesAllStreams]; exact hgoal

theorem detachedClosedDestroysSocket_holds : holds% detachedClosedDestroysSocket := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ r ∈ s.s.streams,
      (streamOf s.s r).detached = true → (streamOf s.s r).phase = "closed" →
      (streamOf s.s r).socketDestroyed = true := fun r hr hdet hcl => by
    rcases inv.detached_implies r hr hdet with hup | ⟨_, hsd⟩
    · rw [hcl] at hup; exact absurd hup (by decide)
    · exact hsd
  simp [detachedClosedDestroysSocket]; exact hgoal

theorem activeStreamsMatchReadyTunnel_holds : holds% activeStreamsMatchReadyTunnel := by
  intro _ _ th s h
  have inv := reachable_inv th s h
  have hgoal : ∀ r ∈ s.s.streams,
      isLivePhase (streamOf s.s r).phase = true →
      s.s.tunnel = "ready" ∧ (streamOf s.s r).tunnelId = s.s.tunnelId := inv.live_matches_tunnel
  simp [activeStreamsMatchReadyTunnel]; exact hgoal
