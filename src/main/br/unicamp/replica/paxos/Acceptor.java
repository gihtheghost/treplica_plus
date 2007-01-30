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

import java.util.ArrayList;
import java.util.HashMap;

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;
import br.unicamp.replica.common.Transport;


/**
 * This class implements the acceptor abstraction of Paxos. The acceptor
 * takes part of ballots, casting votes according to its ledger. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Acceptor {
    
    private Transport transport;
    private Ledger ledger;
    
    /**
     * Creates an acceptor that sends messages through the provided
     * transport and uses the provided ledger. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     */
    public Acceptor(Transport transport, Ledger ledger) {
        this.transport = transport;
        this.ledger = ledger;
    }
    
    
    /**
     * Processes an acceptor message received by the protocol. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public void processMessage(PaxosMessage message, ProcessId sender)
            throws ReplicaIOException, ReplicaSerializationException {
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
     * Processes a <code>PaxosMessage.NEXT_BALLOT</code> message received by the
     * acceptor. Messages referring to a smaller ballot number than the current
     * next ballot number are ignored. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void processNextBallot(PaxosMessage message, ProcessId sender)
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        BallotNumber nextBallot = ledger.getNextBallot(decreeNumber);
        if (nextBallot == null ||
            nextBallot.compareTo(message.getBallotNumber()) < 0) {
            ledger.setNextBallot(decreeNumber, message.getBallotNumber());
            PaxosMessage reply = new PaxosMessage(PaxosMessage.LAST_VOTE,
                    decreeNumber, message.getBallotNumber(),
                    ledger.getPrevVote(decreeNumber), null);
            transport.sendMessage(reply, sender);
        }
    }

    /**
     * Processes a <code>PaxosMessage.NEXT_BALLOT_INACTIVE</code> message
     * received by the proposer. Messages referring to a smaller ballot number
     * than the current inactive next ballot number are ignored. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void processNextBallotInactive(PaxosMessage message, ProcessId sender) 
            throws ReplicaIOException, ReplicaSerializationException {
        long firstDecree = message.getDecreeNumber();
        BallotNumber nextBallotInactive = ledger.getInactiveNextBallot(); 
        if (nextBallotInactive == null ||
            nextBallotInactive.compareTo(message.getBallotNumber()) < 0) {
            ledger.setInactiveNextBallot(message.getBallotNumber());
            ArrayList messages = new ArrayList();
            for (long i = firstDecree; i <= ledger.lastActiveDecree(); i++) {
                if (ledger.isDecided(i)) {
                    PaxosMessage reply =
                        new PaxosMessage(PaxosMessage.SUCCESS, i, null, null,
                                         ledger.read(i));
                    messages.add(reply);
                } else if (ledger.isActive(i)) {
                    BallotNumber nextBallot = ledger.getNextBallot(i);
                    if (nextBallot == null ||
                        nextBallot.compareTo(message.getBallotNumber()) < 0) {
                        ledger.setNextBallot(i, message.getBallotNumber());
                        PaxosMessage reply =
                            new PaxosMessage(PaxosMessage.LAST_VOTE, i, 
                                             message.getBallotNumber(),
                                             ledger.getPrevVote(i), null);
                        messages.add(reply);
                    }
                }
            }
            HashMap extraData = new HashMap();
            extraData.put(PaxosMessage.EXTRA_MESSAGES, messages);
            PaxosMessage reply = new PaxosMessage(PaxosMessage.LAST_VOTE_INACTIVE,
                    Ledger.NULL_COUNTER, message.getBallotNumber(), null,
                    null, extraData);
            transport.sendMessage(reply, sender);
        }
    }

    /**
     * Processes a <code>PaxosMessage.BEGIN_BALLOT</code> message received by
     * the proposer. Messages referring to the wrong ballot number are ignored.
     * <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void processBeginBallot(PaxosMessage message, ProcessId sender) 
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        BallotNumber nextBallot = ledger.getNextBallot(decreeNumber);
        if (nextBallot != null &&
            nextBallot.equals(message.getBallotNumber())) {
            Vote vote = new Vote(nextBallot, message.getProposal());
            ledger.setPrevVote(decreeNumber, vote);
            PaxosMessage reply = new PaxosMessage(PaxosMessage.VOTED,
                    decreeNumber, nextBallot, null, null);
            transport.sendMessage(reply, sender);
        }
    }

}
