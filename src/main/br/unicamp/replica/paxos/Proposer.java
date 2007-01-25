/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.replica.paxos;

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaException;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;
import br.unicamp.replica.common.Transport;


/**
 * This class implements the proposer abstraction of Paxos. The proposer
 * role is performed by the leader and it has the responsability of
 * conducting all ballots. It also advertises the result of old ballots
 * to processes (double acting as distinct learner). <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Proposer {
    
    protected static final int ACTIVE     = 0;
    protected static final int INACTIVE   = 1;
    protected static final int ACTIVATING = 2;

    protected int state;
    protected Transport transport;
    protected Ledger ledger;
    protected int majority;
    protected int timeout;
    protected HashMap ballots;
    protected Thread recoveryThread;
    protected Recovery recovery;
    protected Thread restartThread; 
    
    /**
     * Creates a proposer that sends messages through the provided
     * transport and uses the provided ledger. A proposer also needs
     * to know the number os processes that stablish a majority and
     * how long it should wait for replies from other processes. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     * @param majority the number of processes that stabish a majority.
     * @param timeout the time to wait for replies from the other processes.
     */
    public Proposer(Transport transport, Ledger ledger, int majority,
            int timeout) {
        state = INACTIVE;
        this.transport = transport;
        this.ledger = ledger;
        this.majority = majority;
        this.timeout = timeout;
    }
    
    /**
     * Activates this proposer. This method should be called whenever this
     * process becomes a leader. <p>
     * 
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public void activate()
            throws ReplicaIOException, ReplicaSerializationException {
        if (state == INACTIVE) {
            ballots = new HashMap();
            recovery = new Recovery();
            recovery.startRecovery();
            recoveryThread = new Thread(recovery);
            recoveryThread.start();
            state = ACTIVATING;
        }
    }
    
    /**
     * Deactivates this proposer. This method should be called whenever this
     * process stops being a leader. <p>
     */
    public void deactivate() {
        if (state == ACTIVATING) {
            recoveryThread.interrupt();
            recoveryThread = null;
            recovery = null;
        } else if (state == ACTIVE) {
            restartThread.interrupt();
            restartThread = null;
        }
        ballots = null;
        state = INACTIVE;
    }
    
    /**
     * Processes a proposer message received by the protocol. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public void processMessage(PaxosMessage message, ProcessId sender)
            throws ReplicaIOException, ReplicaSerializationException {
        if (state == ACTIVE) {
            switch (message.getType()) {
            case PaxosMessage.PASS:
                processPass(message);
                break;
            case PaxosMessage.LAST_VOTE:
                processLastVote(message, sender);
                break;
            case PaxosMessage.VOTED:
                processVoted(message, sender);
                break;
            }
        } else if (state == ACTIVATING) {
            switch (message.getType()) {
            case PaxosMessage.LAST_VOTE_INACTIVE:
                recovery.processLastVoteInactive(message, sender);
                break;
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.PASS</code> message received by the
     * proposer. <p>
     * 
     * When asking for a proposal to pass, the sender of a PASS message
     * sets the desired decree number. This happens to allow the sender
     * to discover if its proposal was actually passed without requiring
     * retransmission of the PASS message. If the requested decree number
     * is already taken, a SUCCESS (if it is decided) or a DECREE_ACTIVE
     * (if it is active but undecided) message is sent. If the requested
     * decree number is free (inactive) a BEGIN_BALLOT message is sent
     * to start the final phase of the protocol. <p>
     * 
     * @param message the message received.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    protected void processPass(PaxosMessage message)
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        PaxosMessage reply;
        if (!ledger.isActive(decreeNumber)) {
            BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
            Proposal proposal = message.getProposal();
            Ballot ballot = new Ballot(Ballot.WAITING_VOTED, proposal);
            ballots.put(new Long(decreeNumber), ballot);
            reply = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, decreeNumber,
                                     ballotNumber, null, proposal);
        } else if (!ledger.isDecided(decreeNumber)) {
            reply = new PaxosMessage(PaxosMessage.DECREE_ACTIVE, decreeNumber,
                                     null, null, null);
        } else {
            reply = new PaxosMessage(PaxosMessage.SUCCESS, decreeNumber,
                                     null, null, ledger.read(decreeNumber));
        }
        transport.sendMessage(reply);
    }

    /**
     * Processes a <code>PaxosMessage.LAST_VOTE</code> message received by the
     * proposer. Messages referring to an inexistant ballot or to the wrong
     * ballot number are ignored. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    protected void processLastVote(PaxosMessage message, ProcessId sender) 
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
        if (ballotNumber.equals(message.getBallotNumber())) {
            Ballot ballot = (Ballot) ballots.get(new Long(decreeNumber));
            if (ballot != null &&
                ballot.getState() == Ballot.WAITING_PREV_VOTE) {
                ballot.registerLastVote(sender, message.getVote());
                if (ballot.receivedLastVote() >= majority) {
                    PaxosMessage reply = new PaxosMessage(
                            PaxosMessage.BEGIN_BALLOT, decreeNumber, 
                            ballotNumber, null, ballot.getWinningProposal());
                    transport.sendMessage(reply);
                    ballot.setState(Ballot.WAITING_VOTED);
                }
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.VOTED</code> message received by the
     * proposer. Messages referring to an inexistant ballot or to the wrong
     * ballot number are ignored. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    protected void processVoted(PaxosMessage message, ProcessId sender) 
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
        if (ballotNumber.equals(message.getBallotNumber())) {
            Ballot ballot = (Ballot) ballots.get(new Long(decreeNumber));
            if (ballot != null &&
                ballot.getState() == Ballot.WAITING_VOTED) {
                ballot.registerVoted(sender);
                if (ballot.receivedVoted() >= majority) {
                    ledger.write(decreeNumber, ballot.getWinningProposal());
                    PaxosMessage reply = new PaxosMessage(PaxosMessage.SUCCESS,
                            decreeNumber, null, null, ballot.getWinningProposal());
                    transport.sendMessage(reply);
                }                        
            }
        }
    }
    
    /**
     * This class implements the recovery process. Every timeout milliseconds
     * it restarts recovery. <p>
     * 
     * FIXME: The recovery process has a major problem that affects performance.
     * It is possible for a leader to receive a majority of LAST_VOTES_INACTIVE
     * just before a non-leader (but believing its a leader) does the same
     * with a *greater* ballot number. In this case, all new ballots will
     * timeout at least once until the current leader discovers it must
     * increase its ballot number and start again. That is the normal operation
     * of the algorithm, but the fact that leader has to restart *all* new
     * elections, even with no failures, seriously hits performance. 
     */
    protected class Recovery implements Runnable {
        
        private HashMap answers;

        public void run() {
            while (true) {
                try {
                    Thread.sleep(timeout);
                } catch (InterruptedException e) {
                    return;
                }
                try {
                    startRecovery();
                } catch (ReplicaException e) {
                    throw new RuntimeException(
                            "Exception in Proposer recovery thread. "
                            + "Thread stopped!", e);
                }
            }
        }

        /**
         * Starts (or restarts) the recovery process. <p>
         * 
         * @throws ReplicaSerializationException if a serialization error occurs.
         * @throws ReplicaIOException if an I/O error occurs.
         */
        protected void startRecovery()
                throws ReplicaIOException, ReplicaSerializationException {
            answers = new HashMap();
            BallotNumber ballot = ledger.generateNextBallotNumber();
            for (long i = ledger.firstUndecidedDecree();
                 i <= ledger.lastActiveDecree(); i++) {
                if (ledger.isActive(i)) {
                    ledger.setLastTried(i, ballot);
                }
            }
            ledger.setInactiveLastTried(ballot);
            PaxosMessage message =
                new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                        ledger.firstUndecidedDecree(), 
                        ledger.getInactiveLastTried(), null, null);
            transport.sendMessage(message);
        }
        
        /**
         * Processes a <code>PaxosMessage.LAST_VOTE_INACTIVE</code> message
         * received by the proposer. Messages referring to the wrong ballot
         * number are ignored. <p>
         * 
         * @param message the message received.
         * @param sender the message sender.
         * @throws ReplicaSerializationException if a serialization error occurs.
         * @throws ReplicaIOException if an I/O error occurs.
         */
        protected void processLastVoteInactive(PaxosMessage message, ProcessId sender)
                throws ReplicaIOException, ReplicaSerializationException {
            /* FIXME: Possible race with the resending thread. Check it out.
             * We *must* guarantee that once a majority is reached
             * no more messages will be sent, and that a majority is just
             * reached for the last message sent. */
            BallotNumber ballotNumber = ledger.getInactiveLastTried();
            if (ballotNumber.equals(message.getBallotNumber())) {
                answers.put(sender, message);
            }
            if (answers.size() >= majority) {
                recoveryThread.interrupt();
                recoveryThread = null;
                recovery = null;
                processMessages();
                restartThread = new Thread(new Restart());
                restartThread.start();
                state = ACTIVE;
            }
        }
        
        /**
         * Processes all messages received during the recovery. This method
         * should be called after a majority is reached. It will update
         * the ledger with all SUCCESS messages received and will create
         * and update ballots with the LAST_VOTE messages received. <p>
         * 
         * @throws ReplicaSerializationException if a serialization error occurs.
         * @throws ReplicaIOException if an I/O error occurs.
         */
        private void processMessages()
                throws ReplicaIOException, ReplicaSerializationException {
            for (Iterator i = answers.entrySet().iterator(); i.hasNext(); ) {
                Map.Entry entry = (Entry) i.next();
                ProcessId sender = (ProcessId) entry.getKey();
                List messages = (List) ((PaxosMessage) entry.getValue()).
                    getExtraData().get(PaxosMessage.EXTRA_MESSAGES);
                for (Iterator j = messages.iterator(); j.hasNext(); ) {
                    PaxosMessage message = (PaxosMessage) j.next();
                    long decreeNumber = message.getDecreeNumber();
                    if (message.getType() == PaxosMessage.SUCCESS) {
                        if (!ledger.isDecided(decreeNumber)) {
                            ledger.write(decreeNumber, message.getProposal());
                        }
                        ballots.remove(new Long(decreeNumber));
                    } else if (message.getType() == PaxosMessage.LAST_VOTE) {
                        Ballot ballot = (Ballot) ballots.get(new Long(decreeNumber));
                        if (ballot == null) {
                            ballot = new Ballot(Ballot.WAITING_PREV_VOTE);
                            ballots.put(new Long(decreeNumber), ballot);
                        }
                        processLastVote(message, sender);
                    }
                }
            }
            for (long i = ledger.firstUndecidedDecree();
                 i <= ledger.lastActiveDecree(); i++) {
                if (!ledger.isDecided(i)) {
                    Ballot ballot = (Ballot) ballots.get(new Long(i));
                    if (ballot == null) {
                        ballot = new Ballot(Ballot.WAITING_PREV_VOTE);
                        ballots.put(new Long(i), ballot);
                    }
                }
            }
        }
    }
    
    /**
     * This class implements the proposer timeout. Every roudtrip milliseconds
     * it restarts all elections that have not received a message for
     * roundtrip milliseconds. <p>
     */
    protected class Restart implements Runnable {
        
        public void run() {
            while (true) {
                try {
                    Thread.sleep(timeout);
                } catch (InterruptedException e) {
                    return;
                }
                try {
                    restartBallots();
                } catch (ReplicaException e) {
                    throw new RuntimeException(
                            "Exception in Proposer message receiver thread. "
                            + "Thread stopped!", e);
                }
            }
        }

        /**
         * Restart all stale ballots. <p> 
         * 
         * FIXME: Is it possible for a stablished proposer to have a ballot
         * for a decided decree? Is it possible for a stablished proposer
         * not to have a ballot for an active decree? Should we check if the
         * ledger is in synch with the ballots every time?
         * 
         * @throws ReplicaSerializationException if a serialization error occurs.
         * @throws ReplicaIOException if an I/O error occurs.
         */
        protected void restartBallots() throws ReplicaIOException, ReplicaSerializationException {
            long now = System.currentTimeMillis();
            for (Iterator i = ballots.entrySet().iterator(); i.hasNext(); ) {
                Map.Entry entry = (Entry) i.next();
                long decreeNumber = ((Long) entry.getKey()).longValue();
                Ballot ballot = (Ballot) entry.getValue();
                if (ledger.isDecided(decreeNumber)) {
                    i.remove();
                } else if ((now - ballot.getTimestamp()) > timeout) {
                    ledger.setLastTried(decreeNumber,
                            ledger.generateNextBallotNumber());
                    PaxosMessage reply =
                        new PaxosMessage(PaxosMessage.NEXT_BALLOT,
                                decreeNumber,
                                ledger.getLastTried(decreeNumber),
                                null, null);
                    transport.sendMessage(reply);
                    ballot = new Ballot(Ballot.WAITING_PREV_VOTE,
                                        ballot.getWinningProposal());
                    ballots.put(new Long(decreeNumber), ballot);
                }
            }
        }
    }

}
