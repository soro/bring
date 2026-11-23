From iris.base_logic.lib Require Export mono_nat.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From Bring.SPSC Require Import BankProtocol.

Require Import iris.prelude.options.

Section progress.
  Context `{!mono_natG Σ}.

  (** The reader owns its absolute cursor exclusively. A positive lower bound
      is persistent and can travel from reclamation to a later publication.
      Ticket zero is a lower bound before either endpoint has made a store. *)
  Definition reader_progress γ (pos : nat) : vProp Σ := ⎡mono_nat_auth_own γ 1 pos⎤%I.
  Definition read_through γ (n : nat) : vProp Σ :=
    match n with
    | O => True%I
    | S _ => ⎡mono_nat_lb_own γ n⎤%I
    end.

  Global Instance read_through_persistent γ n : Persistent (read_through γ n).
  Proof. destruct n; apply _. Qed.

  Definition retirement_progress γ i := read_through γ (S i).
  Definition publication_progress γ capacity i := read_through γ (S i - capacity)%nat.

  Lemma reader_progress_alloc : ⊢ (|==> ∃ γ, reader_progress γ 0 : vProp Σ)%I.
  Proof.
    iStartProof. iMod (mono_nat_own_alloc 0) as (γ) "[A _]".
    iModIntro. iExists γ. done.
  Qed.

  Lemma reader_progress_advance γ old new :
    (old ≤ new)%nat →
    reader_progress γ old ==∗ reader_progress γ new ∗ read_through γ new.
  Proof.
    iIntros (Hle) "A". iMod (mono_nat_own_update new Hle with "A") as "[A #LB]".
    iModIntro. iFrame "A". destruct new; done.
  Qed.

  Lemma read_through_mono γ n m :
    (m ≤ n)%nat → read_through γ n -∗ read_through γ m.
  Proof.
    intros Hle. destruct m as [|m]; first by iIntros "_".
    destruct n as [|n]; first lia. apply embed_mono, mono_nat_lb_own_le, Hle.
  Qed.

  (** While issuing ticket [i], its predecessor [i - capacity] has already
      been retired when that predecessor exists. The grant covers the end
      [S i - capacity], using natural subtraction for the initial rotation. *)
  Lemma grant_allows_ticket γ capacity grant i :
    (i < grant + capacity)%nat →
    certified_prefix (retirement_progress γ) grant -∗ publication_progress γ capacity i.
  Proof.
    iIntros (Hspace) "#Grant". rewrite /publication_progress.
    destruct (S i - capacity)%nat as [|j] eqn:E; first done.
    iApply ("Grant" $! j). iPureIntro. lia.
  Qed.

  (** [n] is the absolute end returned by the actual bank acquire. An old
      sample satisfies the same inequality. The check uses the last ticket
      in its prefix and returns the exclusive reader authority. *)
  Lemma acquired_within_capacity γ capacity pos n :
    reader_progress γ pos -∗ certified_prefix (publication_progress γ capacity) n -∗
    ⌜(n ≤ pos + capacity)%nat⌝ ∗ reader_progress γ pos.
  Proof.
    iIntros "A #Prefix". destruct n as [|i]; first (iFrame; iPureIntro; lia).
    iDestruct ("Prefix" $! i with "[%]") as "#Bound"; first lia.
    iEval (unfold publication_progress) in "Bound".
    destruct (S i - capacity)%nat as [|j] eqn:E; first (iFrame; iPureIntro; lia).
    iDestruct (mono_nat_lb_own_valid with "A Bound") as %[_ Hle]. iFrame. iPureIntro. lia.
  Qed.
End progress.
