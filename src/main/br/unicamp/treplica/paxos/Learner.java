/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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

import java.io.Serializable;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Map;
import java.util.Random;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.Transport;


/**
 * This class implements the learner abstraction of Paxos. The learner has
 * the main function of discovering that a decree was passed. In this
 * implementation the learner also manages the delivery queue (asking for
 * retransmission of holes, if necessary) and handles local message proposals
 * (retransmitting until it passes), doubling as the proposer. <p>
 * 
 * FIXME: In rare circunstances it might be possible for the same process
 * to reincarnate with an used process id, generate a proposal with
 * the same counter of another proposal from this id and accept as passed
 * the later instead of the former. The solution to this is to make the
 * message id persistent and to associate the id to the persistent storage.
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Learner {
    
    private Transport transport;
    private AbstractLedger ledger;
    private HashMap pendingProposals;
    private HashMap pendingBallots;
    private long nextToDeliver;
    private LinkedList messageQueue;
    private int maxProcesses;
    private int classicMajority;
    private int fastMajority;
    private int timeToPass;
    private long timestamp;
    private PaxosMessage any;
    
    /**
     * Creates a learner that sends messages through the provided
     * transport and uses the provided ledger. A learner also needs
     * to know the message queue to deliver messages, the number of processes
     * that stablish a majority and how long it should wait for a decree
     * to pass. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     * @param messageQueue the message queue to deliver messages.
     * @param maxProcesses the maximum number of processes.
     * @param classicMajority the number of processes that stablish a classic
     *                        Paxos majority.
     * @param fastMajority the number of processes that stablish a fast
     *                     Paxos majority.
     * @param timeToPass the time to wait for a decree to pass.
     */
    public Learner(Transport transport, AbstractLedger ledger, LinkedList messageQueue,
                   int maxProcesses, int classicMajority, int fastMajority,
                   int timeToPass) {
        this.transport = transport;
        this.ledger = ledger;
        pendingProposals = new HashMap();
        pendingBallots = new HashMap();
        nextToDeliver = 0;
        this.messageQueue = messageQueue;
        this.maxProcesses = maxProcesses;
        this.classicMajority =  classicMajority;
        this.fastMajority =  fastMajority;
        this.timeToPass = timeToPass;
        timestamp = System.currentTimeMillis();
        any = null;
    }
    
    /**
     * Processes a learner message received by the protocol. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void processMessage(PaxosMessage message, ProcessId sender)
            throws TreplicaIOException, TreplicaSerializationException {
        switch (message.getType()) {
        case PaxosMessage.ANY:
            processAny(message);
            break;
        case PaxosMessage.VOTED:
            processVoted(message, sender);
            break;
        case PaxosMessage.SUCCESS:
            processSuccess(message);
            break;
        }
    }

    /**
     * Processes a <code>PaxosMessage.ANY</code> message received by the
     * learner. <p>
     * 
     * @param message the message received.
     */
    private void processAny(PaxosMessage message) {
        if (any == null || 
            (any.getBallotNumber().compareTo(message.getBallotNumber()) < 0)) {
            any = message;
        }
    }
    
    /**
     * Processes a <code>PaxosMessage.VOTED</code> message received by the
     * learner. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processVoted(PaxosMessage message, ProcessId sender) 
            throws TreplicaIOException, TreplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        if (!ledger.isDecided(decreeNumber)) {
            HashMap pendingBallotsForDecree = 
                (HashMap) pendingBallots.get(new Long(decreeNumber));
            if (pendingBallotsForDecree == null) {
                pendingBallotsForDecree = new HashMap();
                pendingBallots.put(new Long(decreeNumber), pendingBallotsForDecree);
            }
            BallotNumber ballotNumber = message.getBallotNumber();
            LearnerBallot ballot = (LearnerBallot)
                pendingBallotsForDecree.get(ballotNumber);
            if (ballot == null) {
                ballot = new LearnerBallot();
                pendingBallotsForDecree.put(ballotNumber, ballot);
            }
            ballot.registerVoted(sender, message.getProposal());
            if ((ballotNumber.isFast() 
                 && ballot.getWinningQuorum() >= fastMajority)
                || (! ballotNumber.isFast() 
                    && ballot.getWinningQuorum() >= classicMajority)) {
                writeDecree(decreeNumber, ballot.getWinningProposal());
            } else if (ballotNumber.isFast()) { /* Collision detection */
                if ((maxProcesses - ballot.receivedVotes() +
                     ballot.getWinningQuorum()) < fastMajority &&
                     pendingProposals.containsKey(new Long(decreeNumber))) {
                    Proposal pending =
                        (Proposal) pendingProposals.get(new Long(decreeNumber));
                    PaxosMessage reply = 
                        new PaxosMessage(PaxosMessage.PASS, decreeNumber,
                                         null, null, pending);
                    transport.sendMessage(reply);
                }
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.SUCCESS</code> message received by the
     * learner. <p>
     * 
     * @param message the message received.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processSuccess(PaxosMessage message) 
            throws TreplicaIOException, TreplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        if (!ledger.isDecided(decreeNumber)) {
            writeDecree(decreeNumber, message.getProposal());
        }
    }

    /**
     * Writes a decree in the ledger and delivers messages. <p>
     * 
     * @param decreeNumber the decree number.
     * @param proposal the final proposal.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void writeDecree(long decreeNumber, Proposal proposal)
            throws TreplicaIOException, TreplicaSerializationException {
        ledger.write(decreeNumber, proposal);
        deliver();
        if (decreeNumber > nextToDeliver) {
            removePending(decreeNumber, proposal);
        }
    }

    /**
     * Starts the process of ordering a message. This learner will create a
     * proposal and ask the coordinator to pass the proposal. It will monitor
     * this proposal (resending it, if necessary) until it is passed or
     * the learner crashes. <p>
     * 
     * @param message the message to be ordered.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void order(Serializable message) throws TreplicaIOException, TreplicaSerializationException {
        Proposal proposal =
            new Proposal(transport.getId(), new Random().nextLong(), message);
        addPending(proposal);
    }

    /**
     * Requests that a new proposal be passed. This methods selects a suitable
     * decree number and sends a suitable request to pass this proposal as
     * this decree. <p>
     * 
     * @param proposal the proposal
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void addPending(Proposal proposal) 
            throws TreplicaIOException, TreplicaSerializationException {
        long nextDecree = ledger.lastActiveDecree() + 1;
        while (pendingProposals.containsKey(new Long(nextDecree))) {
            nextDecree++;
        }
        pendingProposals.put(new Long(nextDecree), proposal);
        PaxosMessage request;
        BallotNumber inactiveNextBallot = ledger.getInactiveNextBallot();
        if (any != null && (any.getDecreeNumber() <= nextDecree) &&
            (inactiveNextBallot == null ||
             ! (any.getBallotNumber().compareTo(inactiveNextBallot) < 0))) {
            request = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, nextDecree,
                                       any.getBallotNumber(), null, proposal);
        } else {
            request = new PaxosMessage(PaxosMessage.PASS, nextDecree, null,
                                       null, proposal);
        }
        transport.sendMessage(request);
    }
    
    /**
     * Registers that a the proposal has passed as the decree number. If
     * there is a pending proposal for this decree number and the proposals
     * don't match, the pending proposal is reasigned to a new decree
     * number. <p>
     * 
     * @param decreeNumber the decree number
     * @param proposal the proposal
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void removePending(long decreeNumber, Proposal proposal)
            throws TreplicaIOException, TreplicaSerializationException {
        Proposal pendingProposal =
            (Proposal) pendingProposals.remove(new Long(decreeNumber));
        if (pendingProposal != null && ! pendingProposal.equals(proposal)) {
            addPending(pendingProposal);
        }
        pendingBallots.remove(new Long(nextToDeliver));
    }
    
    /**
     * Process a clock tick generated by the protocol. <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void processTick() throws TreplicaIOException, TreplicaSerializationException {
        if ((System.currentTimeMillis() - timestamp) > timeToPass) {
            deliver();
            findGaps();
            retryProposals();
            timestamp = System.currentTimeMillis();
        }
    }

    /**
     * Delivers all messages associated with decided decrees that have
     * not been delivered, and which delivery does not create gaps. <p> 
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void deliver() 
            throws TreplicaIOException, TreplicaSerializationException {
        while (ledger.isDecided(nextToDeliver)) {
            Proposal proposal = ledger.read(nextToDeliver);
            if (proposal != null) {
                Serializable message = proposal.getMessage();
                synchronized (messageQueue) {
                    messageQueue.addLast(message);
                    messageQueue.notify();
                }
            }
            removePending(nextToDeliver, proposal);
            nextToDeliver++;
        }
    }
    
    /**
     * Finds all gaps in the message sequence and sends a
     * <code>PaxosMessage.PASS</code> message for each gap. <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void findGaps() 
            throws TreplicaIOException, TreplicaSerializationException {
        for (long i = nextToDeliver; i < ledger.lastDecidedDecree(); i++) {
            if (!ledger.isDecided(i) && 
                !pendingProposals.containsKey(new Long(i))) {
                PaxosMessage message = 
                    new PaxosMessage(PaxosMessage.PASS, i, null, null, null);
                transport.sendMessage(message);
            }
        }
    }
    
    /**
     * Sends a <code>PaxosMessage.PASS</code> message for all pending
     * proposals. <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void retryProposals()
            throws TreplicaIOException, TreplicaSerializationException {
        for (Iterator i = pendingProposals.entrySet().iterator(); i.hasNext(); ) {
            Map.Entry entry = (Map.Entry) i.next();
            long decreeNumber = ((Long) entry.getKey()).longValue();
            Proposal proposal = (Proposal) entry.getValue();
            PaxosMessage message =
                new PaxosMessage(PaxosMessage.PASS, decreeNumber, null, 
                                 null, proposal);
            transport.sendMessage(message);
        }
    }

}
