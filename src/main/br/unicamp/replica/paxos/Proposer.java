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

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;
import br.unicamp.replica.common.Transport;


/**
 * This class implements the proposer abstraction of Paxos. <p>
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
    protected HashMap ballots;
    
    /**
     * Creates a proposer that sends messages through the provided
     * transport and uses the provided ledger. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     * @param majority the number of processes that stabish a majority.
     */
    public Proposer(Transport transport, Ledger ledger, int majority) {
        state = INACTIVE;
        this.transport = transport;
        this.ledger = ledger;
        this.majority = majority;
    }
    
    public void activate() {
        ballots = new HashMap();
        ledger.setInactiveLastTried(ledger.generateNextBallotNumber());
        
//        /* Search the ledger to discover all elections that need to be
//         * started and start them
//         */
//        synchronized (ledger) {
//            BallotNumber ballotNumber = ledger.generateNextBallotNumber();
//            for (long i = ledger.firstUndecidedDecree();
//                 i <= ledger.lastActiveDecree(); i++) {
//                Ballot ballot = new Ballot();
//                ballots.put(new Long(i), ballot);
//                ledger.setLastTried(i, ballotNumber);
//                Serializable proposal;
//                /* Create ledger.isDecided */
//                if (ledger.isActive(i)) {
//                    proposal = null;
//                } else {
//                    proposal = null;
//                }
//                /* Send message */
//            }
//            ledger.setInactiveLastTried(ballotNumber);
//            /* Send special next ballot message for all greater than last active */ 
//        }
//        /*
//         * Start the timeout timer
//         */
        
        state = ACTIVE;
    }
    
    public void deactivate() {
        /*
         * Stop the timeout timer
         */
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
                long decreeNumber = ledger.lastActiveDecree() + 1;
                BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
                Vote vote = message.getVote();
                Ballot ballot = new Ballot(vote);
                ballots.put(new Long(decreeNumber), ballot);
                PaxosMessage reply = new PaxosMessage(PaxosMessage.BEGIN_BALLOT,
                        decreeNumber, ballotNumber, vote, null);
                transport.sendMessage(reply);
                break;
            case PaxosMessage.LAST_VOTE:
                decreeNumber = message.getDecreeNumber();
                ballotNumber = ledger.getLastTried(decreeNumber);
                if (ballotNumber.equals(message.getBallotNumber())) {
                    ballot = (Ballot) ballots.get(new Long(decreeNumber));
                    if (ballot != null &&
                        ballot.getState() == Ballot.WAITING_PREV_VOTE) {
                        ballot.registerLastVote(message.getVoteBallotNumber(),
                                sender, message.getVote());
                        if (ballot.receivedLastVote() >= majority) {
                            reply = new PaxosMessage(PaxosMessage.BEGIN_BALLOT,
                                    decreeNumber, ballotNumber,
                                    ballot.winningVote(), null);
                            transport.sendMessage(reply);
                            ballot.setState(Ballot.WAITING_VOTED);
                        }
                    }
                }
            case PaxosMessage.VOTED:
                decreeNumber = message.getDecreeNumber();
                ballotNumber = ledger.getLastTried(decreeNumber);
                if (ballotNumber.equals(message.getBallotNumber())) {
                    ballot = (Ballot) ballots.get(new Long(decreeNumber));
                    if (ballot != null &&
                        ballot.getState() == Ballot.WAITING_VOTED) {
                        ballot.registerVoted(sender);
                        if (ballot.receivedVoted() >= majority) {
                            ledger.write(decreeNumber, ballot.winningVote());
                            reply = new PaxosMessage(PaxosMessage.SUCCESS,
                                    decreeNumber, null,
                                    ballot.winningVote(), null);
                            transport.sendMessage(reply);
                        }                        
                    }
                }
            }
        } else if (state == ACTIVATING) {
            switch (message.getType()) {
            case PaxosMessage.LAST_VOTE_INACTIVE:
            }
        }
    }
    
    
    
    /**
     * This class implements the proposer timeout. Every roudtrip milliseconds
     * it restarts all elections that have not received a message for
     * roundtrip milliseconds. <p>
     */
    protected class Tick implements Runnable {
        public void run() {
            while (true) {
//                try {
//                    try {
//                        Thread.sleep(1);
//                    } catch (InterruptedException e) {
//                    }
//                    
//                } catch (ReplicaException e) {
//                    throw new RuntimeException(
//                            "Exception in Proposer message receiver thread. "
//                            + "Thread stopped!", e);
//                }
            }
        }
    }

}
