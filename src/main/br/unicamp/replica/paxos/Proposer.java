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
 * This class implements the proposer abstraction of Paxos. <p>
 * 
 * FIXME: Check at message receives if a ballot exists and if it is decided.
 * Ignore when it don't exist, send SUCCESS if it it decided.
 * FIXME: Make an explicit no-op decree. 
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
    
    public void activate()
            throws ReplicaIOException, ReplicaSerializationException {
        ballots = new HashMap();
        recovery = new Recovery();
        recovery.startRecovery();
        recoveryThread = new Thread(recovery);
        recoveryThread.start();
        state = ACTIVATING;
    }
    
    public void deactivate() {
        restartThread.interrupt();
        restartThread = null;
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
     * FIXME: Make a resquest for a proposal to be for a specific decree
     * number, so the requester can know if it was passed.
     * 
     * @param message the message received.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    protected void processPass(PaxosMessage message)
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = ledger.lastActiveDecree() + 1;
        BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
        Vote vote = message.getVote();
        Ballot ballot = new Ballot(Ballot.WAITING_VOTED, vote.getProposal());
        ballots.put(new Long(decreeNumber), ballot);
        PaxosMessage reply = new PaxosMessage(PaxosMessage.BEGIN_BALLOT,
                decreeNumber, ballotNumber, vote, null);
        transport.sendMessage(reply);
    }

    /**
     * Processes a <code>PaxosMessage.LAST_VOTE</code> message received by the
     * proposer. <p>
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
                    if (ballot.getWinningProposal() == null) {
                        /* FIXME: Generate no-op vote using standard mechanism. */
                        //ballot.setWinningVote(new Vote(transport.getId(), -1, null));
                    }
                    /* FIXME: This reply is wrong. */
                    PaxosMessage reply = new PaxosMessage(
                            PaxosMessage.BEGIN_BALLOT, decreeNumber, 
                            ballotNumber, null, null);
                    transport.sendMessage(reply);
                    ballot.setState(Ballot.WAITING_VOTED);
                }
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.VOTED</code> message received by the
     * proposer. <p>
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
                    /* FIXME: These two are wrong. */
//                    ledger.write(decreeNumber, ballot.getWinningVote());
//                    PaxosMessage reply = new PaxosMessage(PaxosMessage.SUCCESS,
//                            decreeNumber, null, ballot.getWinningVote(), null);
//                    transport.sendMessage(reply);
                }                        
            }
        }
    }
    
    /**
     * This class implements the recovery process. <p>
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
            ledger.setInactiveLastTried(ledger.generateNextBallotNumber());
            // FIXME: Also set lastTried for all active.
            PaxosMessage message =
                new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                        ledger.firstUndecidedDecree(), 
                        ledger.getInactiveLastTried(), null, null);
            transport.sendMessage(message);
        }
        
        /**
         * Processes a <code>PaxosMessage.LAST_VOTE_INACTIVE</code> message
         * received by the proposer. <p>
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
        
        private void processMessages()
                throws ReplicaIOException, ReplicaSerializationException {
            for (Iterator i = answers.entrySet().iterator(); i.hasNext(); ) {
                Map.Entry entry = (Entry) i.next();
                ProcessId sender = (ProcessId) entry.getKey();
                List messages = (List) ((PaxosMessage) entry.getValue()).
                    getExtraData().get(PaxosMessage.EXTRA_MESSAGES);
                for (Iterator j = messages.iterator(); j.hasNext(); ) {
                    PaxosMessage message = (PaxosMessage) i.next();
                    long decreeNumber = message.getDecreeNumber();
                    if (message.getType() == PaxosMessage.SUCCESS) {
                        if (ledger.read(decreeNumber) == null) {
                            ledger.write(decreeNumber, message.getVote());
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
            /**
             * FIXME: Check if this loop males sense in all boundary conditions.
             */
            for (long i = ledger.firstUndecidedDecree();
                 i <= ledger.lastActiveDecree(); i++) {
                if (ledger.isActive(i) && ledger.read(i) == null) {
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
         * @throws ReplicaSerializationException if a serialization error occurs.
         * @throws ReplicaIOException if an I/O error occurs.
         */
        protected void restartBallots() throws ReplicaIOException, ReplicaSerializationException {
            for (Iterator i = ballots.keySet().iterator(); i.hasNext(); ) {
                Map.Entry entry = (Entry) i.next();
                long decreeNumber = ((Long) entry.getKey()).longValue();
                Ballot ballot = (Ballot) entry.getValue();
                long now = System.currentTimeMillis();
                if (ledger.read(decreeNumber) != null) {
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
