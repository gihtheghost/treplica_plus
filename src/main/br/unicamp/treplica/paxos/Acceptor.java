/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.paxos;

import java.util.ArrayList;
import java.util.HashMap;

import br.unicamp.treplica.common.TransportId;
import br.unicamp.treplica.paxos.ledger.Ledger;

/**
 * This class implements the acceptor abstraction of Paxos. The acceptor
 * takes part of ballots, casting votes according to its ledger. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Acceptor {
    
    private Secretary secretary;
    
    /**
     * Creates an acceptor that accesses the ledger and sends messages through
     * the provided secretary. <p>
     * 
     * @param secretary the secretary that handles I/O.
     */
    public Acceptor(Secretary secretary) {
        this.secretary = secretary;
    }
    
    
    /**
     * Processes an acceptor message received by the protocol. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     */
    public void processMessage(PaxosMessage message, TransportId sender) {
        switch (message.getType()) {
        case PaxosMessage.NEXT_BALLOT:
            processNextBallot(message, sender);
            break;
        case PaxosMessage.NEXT_BALLOT_INACTIVE:
            processNextBallotInactive(message, sender);
            break;
        case PaxosMessage.BEGIN_BALLOT:
            processBeginBallot(message, sender);
            break;
        }
    }

    /**
     * Processes a <code>PaxosMessage.NEXT_BALLOT</code> message received by
     * the acceptor. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     */
    private void processNextBallot(PaxosMessage message, TransportId sender) {
        PaxosMessage reply = 
            replyNextBallot(message.getDecreeNumber(), message.getBallotNumber());
        if (reply != null) {
            secretary.queueMessage(reply, sender);
        }
    }


    /**
     * Creates the appropriate reply for a <code>PaxosMessage.NEXT_BALLOT</code>
     * message. Messages referring to a smaller ballot number than the current
     * next ballot number are ignored if created by the same process, if not, a
     * <code>PaxosMessage.LARGER_BALLOT</code> is created. <p>
     * 
     * @param decree the decree the message refers to.
     * @param ballot the message ballot number.
     * @return the reply, or <code>null</code> if the message is ignored.
     */
    private PaxosMessage replyNextBallot(long decree, BallotNumber ballot) {
        Ledger ledger = secretary.getLedger();
        BallotNumber nextBallot = ledger.getNextBallot(decree);
        PaxosMessage reply = null;
        if (nextBallot == null || nextBallot.compareTo(ballot) < 0) {
            ledger.setNextBallot(decree, ballot);
            reply = new PaxosMessage(secretary.getPaxosId(),
                    PaxosMessage.LAST_VOTE, decree, ballot, 
                    ledger.getPrevVote(decree), null);
        } else if (nextBallot.getPaxosId() != ballot.getPaxosId()) {
            reply = new PaxosMessage(secretary.getPaxosId(),
                    PaxosMessage.LARGER_BALLOT, decree, nextBallot, null, null);
        }
        return reply;
    }

    /**
     * Processes a <code>PaxosMessage.NEXT_BALLOT_INACTIVE</code> message
     * received by the acceptor. Messages referring to a smaller ballot number
     * than the current inactive next ballot number are ignored if created by
     * the same process, if not, a <code>PaxosMessage.LARGER_BALLOT</code> is
     * sent. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     */
    private void processNextBallotInactive(PaxosMessage message, TransportId sender) {
        Ledger ledger = secretary.getLedger();
        long firstDecree = message.getDecreeNumber();
        BallotNumber nextBallotInactive = ledger.getInactiveNextBallot(); 
        if (nextBallotInactive == null ||
            nextBallotInactive.compareTo(message.getBallotNumber()) < 0) {
            ledger.setInactiveNextBallot(message.getBallotNumber());
            ArrayList<PaxosMessage> messages = new ArrayList<PaxosMessage>();
            for (long i = firstDecree; i <= ledger.lastActiveDecree(); i++) {
                if (ledger.isDecided(i)) {
                    PaxosMessage reply =
                        new PaxosMessage(secretary.getPaxosId(),
                                PaxosMessage.SUCCESS, i, null, null, 
                                ledger.read(i));
                    messages.add(reply);
                } else if (ledger.isActive(i)) {
                    PaxosMessage reply =
                        replyNextBallot(i, message.getBallotNumber());
                    if (reply != null) {
                        messages.add(reply);
                    }
                }
            }
            HashMap<Integer, Object> extraData = new HashMap<Integer, Object>();
            extraData.put(PaxosMessage.EXTRA_MESSAGES, messages);
            PaxosMessage reply = new PaxosMessage(secretary.getPaxosId(),
                    PaxosMessage.LAST_VOTE_INACTIVE, Ledger.NULL_COUNTER,
                    message.getBallotNumber(), null, null, extraData);
            secretary.queueMessage(reply, sender);
        } else if (nextBallotInactive.getPaxosId() != 
                   message.getBallotNumber().getPaxosId()) {
            PaxosMessage reply = new PaxosMessage(secretary.getPaxosId(),
                    PaxosMessage.LARGER_BALLOT, Ledger.NULL_COUNTER,
                    nextBallotInactive, null, null);
            secretary.queueMessage(reply, sender);
        }
    }

    /**
     * Processes a <code>PaxosMessage.BEGIN_BALLOT</code> message received by
     * the acceptor. Messages referring to the wrong ballot number are ignored.
     * <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     */
    private void processBeginBallot(PaxosMessage message, TransportId sender) {
        Ledger ledger = secretary.getLedger();
        long decreeNumber = message.getDecreeNumber();
        BallotNumber ballot = message.getBallotNumber();
        BallotNumber nextBallot = ledger.getNextBallot(decreeNumber);
        Vote prevVote = ledger.getPrevVote(decreeNumber);
        if ((nextBallot == null || ! (nextBallot.compareTo(ballot) > 0)) &&
            (prevVote == null || prevVote.getBallotNumber().compareTo(ballot) < 0)) {
            Vote vote = new Vote(ballot, message.getProposal());
            if (nextBallot == null || nextBallot.compareTo(ballot) < 0) {
                ledger.setNextBallot(decreeNumber, ballot);
            }
            ledger.setPrevVote(decreeNumber, vote);
            Proposal proposalReference = message.getProposal(); 
            if (proposalReference != null) {
                proposalReference = 
                    new Proposal(proposalReference.getId(), null);
            }
            PaxosMessage reply = new PaxosMessage(secretary.getPaxosId(),
                    PaxosMessage.VOTED, decreeNumber, ballot, null,
                    proposalReference);
            secretary.queueMessage(reply);
        } else if (nextBallot != null && nextBallot.compareTo(ballot) > 0) {
            PaxosMessage reply = new PaxosMessage(secretary.getPaxosId(),
                    PaxosMessage.LARGER_BALLOT, decreeNumber, nextBallot, null,
                    null);
            secretary.queueMessage(reply, sender);
        }
    }

}
