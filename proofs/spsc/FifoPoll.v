From Coq Require Import ZArith Lia List.
From orc11 Require Import progress.
From Bring.SPSC Require Import BankGeometry Capacity BankHistory BankExecution FifoExecution.
Require Import stdpp.options.

Open Scope Z_scope.

Section Projection.
  Context `{!LocFacts loc}.
  Variable modulus : Z.
  Local Notation store := (@bank_store loc _ modulus).
  Local Notation tag := (store_end modulus).
  Local Notation msg := (store_message modulus).

  (** The physical log has a write for each bank touched by a batch. The FIFO
      ledger represents that batch once, newest first, and starts at zero.
      Writes carrying equal machine words may still have different tags. *)
  Definition publication_ends (log : list store) : list nat :=
    List.nodup Nat.eq_dec
      (List.map (fun e => Z.to_nat (tag e)) (List.rev log) ++ [0%nat]).

  Lemma log_member_published log e :
    List.In e log -> List.In (Z.to_nat (tag e)) (publication_ends log).
  Proof.
    intros Hin. apply nodup_In, in_or_app. left. apply in_map_iff. exists e. split; first done.
    exact (proj1 (List.in_rev log e) Hin).
  Qed.

  Context {A : Type}.
  Variables (capacity segment : nat) (stride banks : Z) (address : Z -> loc).
  Local Notation C := (Z.of_nat capacity).
  Local Notation Sg := (Z.of_nat segment).
  Local Notation ledger x := (history modulus (banks_at modulus x)).
  Local Notation created := (scheduled_from_creation modulus C stride banks address Sg).
  Local Notation step := (scheduled_step modulus C stride banks address Sg).

  Lemma initial_ledger : publication_ends [] = [0%nat].
  Proof. reflexivity. Qed.

  (** Match an actual bank-loop step against the FIFO release ledger. The
      first store of a batch publishes its staged items. Further stores with
      the same absolute tag, initialization stores, and steps without a bank
      write leave this projection unchanged. The caller supplies the payload
      frontier at a nonzero publication, after all staging has finished. *)
  Theorem bank_step_projects_publication q x y :
    step x y -> reachable capacity segment modulus q ->
    (0 < capacity)%nat -> (0 < segment)%nat -> 3 * C < modulus ->
    publications q = publication_ends (ledger x) ->
    (issued (room_at modulus y) = 0 \/
     issued (room_at modulus y) = Z.of_nat (length (inputs q))) ->
    exists q' : @fifo_state A,
      (q' = q \/ fifo_step capacity segment modulus q q') /\
      publications q' = publication_ends (ledger y).
  Proof.
    intros [Hbank _ Hsync] Hreach Hcap Hseg Hmargin Hproj Hfront.
    destruct Hbank as [[source|] p W M Hloop Hmem]; last by exists q; auto.
    simpl in Hsync |- *.
    have Htag : tag source = issued_end p by inversion Hloop; subst; simpl; assumption.
    set (n := Z.to_nat (tag source)).
    set (older := List.map (fun e => Z.to_nat (tag e)) (List.rev (ledger x)) ++ [0%nat]).
    have Hq : publications q = List.nodup Nat.eq_dec older by exact Hproj.
    rewrite /publication_ends List.rev_app_distr /=.
    change (exists q', (q' = q \/ fifo_step capacity segment modulus q q') /\
      publications q' = List.nodup Nat.eq_dec (n :: older)).
    simpl. destruct (List.in_dec Nat.eq_dec n older) as [Hdup|Hnew].
    - exists q. auto.
    - have Hzero : List.In 0%nat older by (apply in_or_app; simpl; auto).
      have Hend : n = length (inputs q).
      { destruct Hfront as [Hzeroed|Hlen]; unfold n; rewrite Htag Hsync.
        - rewrite Hzeroed. exfalso. apply Hnew. unfold n. by rewrite Htag Hsync Hzeroed.
        - by rewrite Hlen Nat2Z.id. }
      have Hnotin : ~ List.In n (publications q).
      { rewrite Hq. intros H. apply Hnew. by apply nodup_In in H. }
      have Hhead : List.In (public_end q) (publications q).
      { have Hin : List.In 0%nat (publications q) by (rewrite Hq; now apply nodup_In).
        unfold public_end. destruct (publications q); [contradiction|simpl; auto]. }
      have Hbound := published_initialized _ _ (reachable_ok _ _ _ Hcap Hseg Hmargin _ Hreach).
      have Hlt : (public_end q < length (inputs q))%nat.
      { destruct (Nat.eq_dec (public_end q) n) as [E|E]; [exfalso; apply Hnotin; by rewrite -E|lia]. }
      eexists. split; [right; exact (publish _ _ _ q Hlt)|]. simpl. by rewrite Hend Hq.
  Qed.

  (** Agreement at a reader slow path. The consumer has exhausted its cache.
      Two projections of the same execution must agree on completed reads and
      on the sequence of releases, including batches currently publishing. *)
  Record at_poll (q : @fifo_state A) (x : @scheduled loc _ modulus) := {
    same_publications : publications q = publication_ends (ledger x);
    cache_drained : length (returned q) = cached q;
    same_reader : consumed (room_at modulus x) = Z.of_nat (length (returned q))
  }.

  (** Apply the Rust guard to the word actually returned by the acquire. *)
  Definition after_poll (q : @fifo_state A) (word : Z) :=
    let r := length (returned q) in
    let pos_word := Z.of_nat r mod modulus in
    let limit := if rust_available modulus C word pos_word
                 then (r + Z.to_nat ((word - pos_word) mod modulus))%nat else r in
    Fifo (slots q) (inputs q) (returned q) (publications q)
         limit (reclamations q) (acquired q).

  (** A successful read supplies the physical source for the next repoll. A
      stale read keeps the drained reader position, allowing a retry. *)
  Record projected_poll (q : @fifo_state A) (x : @scheduled loc _ modulus)
      (sample : message loc Z) (word : Z) : Prop := {
    poll_transition : fifo_step capacity segment modulus q (after_poll q word);
    sampled_publication : exists source : store, List.In source (ledger x) /\
      msg source = sample /\
      cached (after_poll q word) = Nat.max (length (returned q)) (Z.to_nat (tag source))
  }.

  Lemma source_to_poll q x (source : store) word :
    0 < C -> 0 < Sg -> 3 * C < modulus -> at_poll q x -> List.In source (ledger x) ->
    Z.of_nat (length (returned q)) - 2 * C <= tag source <= Z.of_nat (length (returned q)) + C ->
    (msg source).(mbase).(mval) = VVal word ->
    projected_poll q x (msg source) word.
  Proof.
    intros Hcap Hseg Hmod [Hlog Hdrain _] Hin [Hage Hlead] Hraw.
    pose proof (store_word modulus source) as Hw.
    pose proof (store_end_nonnegative modulus source) as Hpos.
    assert (Hword : word = tag source mod modulus) by congruence.
    have Eword : word = Z.of_nat (Z.to_nat (tag source)) mod modulus
      by rewrite Z2Nat.id; [exact Hword | done].
    split; unfold after_poll; rewrite (rust_available_eq_range modulus C word _ ltac:(lia)) Eword.
    - apply (poll capacity segment modulus q (Z.to_nat (tag source))); first done.
      + rewrite Hlog. now apply log_member_published.
      + lia.
    - exists source. split; first done. split; first reflexivity.
      apply (poll_cache_value capacity segment modulus); lia.
  Qed.

  (** Bootstrap from a real load before the first successful read. *)
  Theorem initial_poll_is_fifo_step q x R tr sample R' word :
    created x -> at_poll q x -> length (returned q) = 0%nat ->
    0 < stride -> 0 < banks -> 0 < C -> 3 * C < modulus -> 0 < Sg ->
    sample.(mloc) = address (bank_index stride banks 0) ->
    read_step R (mem modulus (banks_at modulus x)) tr sample AcqRel R' ->
    sample.(mbase).(mval) = VVal word ->
    projected_poll q x sample word.
  Proof.
    intros Hcreate Hproj Hz Hs Hb Hc Hm Hseg Haddr Hread Hw.
    have Hzero : consumed (room_at modulus x) = 0 by rewrite (same_reader _ _ Hproj) Hz.
    destruct (scheduled_initial_poll modulus C stride banks address Sg x R tr sample R' word
      Hcreate Hs Hb Hc Hm Hseg Hzero Haddr Hread Hw) as (b & Hbmem & Eb & Hends & _).
    rewrite -Eb. apply source_to_poll; try assumption; [rewrite Hz; simpl; lia|by rewrite Eb].
  Qed.

  (** An exhausted reader remembers which release installed its absolute
      cache end. Matching a location and its raw word alone would lose the
      counter incarnation. The physical load determines the source of the
      next poll and the admissible age of its returned word. *)
  Theorem repoll_is_fifo_step q earlier now previous R tr R' Rnext trnext sample Rnext'
      prior_bank prior_word word :
    created earlier -> rtc step earlier now -> at_poll q now ->
    List.In previous (ledger earlier) -> tag previous = Z.of_nat (length (returned q)) ->
    0 < stride -> 0 < banks -> stride * banks <= C -> 3 * C < modulus ->
    (stride * banks | modulus) -> 0 < Sg -> 0 <= prior_bank < banks ->
    (msg previous).(mloc) = address prior_bank ->
    read_step R (mem modulus (banks_at modulus earlier)) tr (msg previous) AcqRel R' ->
    (msg previous).(mbase).(mval) = VVal prior_word -> R'.(cur) ⊑ Rnext.(cur) ->
    sample.(mloc) = address (bank_index stride banks prior_word) ->
    read_step Rnext (mem modulus (banks_at modulus now)) trnext sample AcqRel Rnext' ->
    sample.(mbase).(mval) = VVal word ->
    projected_poll q now sample word.
  Proof.
    intros Hcreate Hrun Hproj Hp Hticket Hs Hb Hc Hmod Hdiv Hseg Hi
      Hbank Hread Hword Hgrows Hloc Hpoll Hraw.
    destruct (scheduled_repoll modulus C stride banks address Sg earlier now
      R tr (msg previous) R' Rnext trnext sample Rnext' prior_bank prior_word word
      Hcreate Hrun Hs Hb Hc Hmod Hdiv Hseg Hi Hbank Hread Hword Hgrows Hloc Hpoll Hraw)
      as (a & b & Ha & Ea & Hbin & Eb & Hfloor & Hbounds).
    have Hcreated := project_creation _ _ _ _ _ _ _ Hcreate.
    have Hsorted := proj1 (order_ok _ _ _ _ _ _ (reachable_execution _ _ _ _ _ _ Hcreated)).
    have Hsame : tag a = tag previous.
    { apply Z.le_antisymm.
      - eapply (bank_timestamp_orders_ends modulus (ledger earlier) Hsorted a previous);
          try eassumption; rewrite Ea; reflexivity.
      - eapply (bank_timestamp_orders_ends modulus (ledger earlier) Hsorted previous a);
          try eassumption; rewrite Ea; reflexivity. }
    destruct (Hbounds ltac:(rewrite Hsame Hticket; exact (same_reader _ _ Hproj))) as [Hlead _].
    rewrite -Eb. apply source_to_poll; try assumption; [nia|lia|by rewrite Eb].
  Qed.
End Projection.
