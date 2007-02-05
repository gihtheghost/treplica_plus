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

import java.io.Serializable;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Map;

import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;
import br.unicamp.replica.common.Transport;


/**
 * This class implements the learner abstraction of Paxos. The learner has
 * the main function of discovering that a decree was passed. In this
 * implementation the learner also manages the delivery queue (asking for
 * retransmission of holes, if necessary) and handles local message proposals
 * (retransmitting until it passes). <p>
 * 
 * FIXME: In rare circunstances it might be possible for the same process
 * to reincarnate with an used process id, generate a proposal with
 * the same counter of another proposal from this id and accept as passed
 * the later instead of the former. 
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Learner {
    
    private Transport transport;
    private Ledger ledger;
    private long proposalCounter;
    private HashMap pendingProposals;
    private long nextToDeliver;
    private LinkedList messageQueue;
    private int timeToPass;
    private long timestamp;
    
    /**
     * Creates a learner that sends messages through the provided
     * transport and uses the provided ledger. A learner also needs
     * to know the message queue to deliver messages and how long it
     * should wait for a decree to pass. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     * @param messageQueue the message queue to deliver messages.
     * @param timeToPass the time to wait for a decree to pass.
     */
    public Learner(Transport transport, Ledger ledger, LinkedList messageQueue,
                   int timeToPass) {
        this.transport = transport;
        this.ledger = ledger;
        proposalCounter = 0;
        pendingProposals = new HashMap();
        nextToDeliver = 0;
        this.messageQueue = messageQueue;
        this.timeToPass = timeToPass;
        timestamp = 0;
    }
    
    /**
     * Processes a learner message received by the protocol. <p>
     * 
     * @param message the message received.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public void processMessage(PaxosMessage message)
            throws ReplicaIOException, ReplicaSerializationException {
        switch (message.getType()) {
        case PaxosMessage.SUCCESS:
            processSuccess(message);
            break;
        case PaxosMessage.DECREE_ACTIVE:
            processDecreeActive(message);
            break;
        }
    }

    /**
     * Processes a <code>PaxosMessage.SUCCESS</code> message received by the
     * learner. <p>
     * 
     * @param message the message received.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void processSuccess(PaxosMessage message) 
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        if (!ledger.isDecided(decreeNumber)) {
            ledger.write(decreeNumber, message.getProposal());
            deliver();
            if (decreeNumber > nextToDeliver) {
                Proposal proposal =
                    (Proposal) pendingProposals.remove(new Long(decreeNumber));
                if (proposal != null && !proposal.equals(message.getProposal())) {
                    requestPass(proposal);
                }
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.DECREE_ACTIVE</code> message received by
     * the learner. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void processDecreeActive(PaxosMessage message) 
            throws ReplicaIOException, ReplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        Proposal proposal =
            (Proposal) pendingProposals.remove(new Long(decreeNumber));
        if (proposal != null) {
            requestPass(proposal);
        }
    }

    /**
     * Starts the process of ordering a message. This learner will create a
     * proposal and ask the proposer to pass the proposal. It will monitor
     * this proposal (resending it, if necessary) until it is passed or
     * the learner crashes. <p>
     * 
     * @param message the message to be ordered.
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public void order(Serializable message) throws ReplicaIOException, ReplicaSerializationException {
        Proposal proposal =
            new Proposal(transport.getId(), proposalCounter, message);
        proposalCounter++;
        requestPass(proposal);
    }

    /**
     * Requests that a proposal be passed. This methods selects a suitable
     * decree number and sends a request to the leader to pass this
     * proposal as this decree. <p>
     * 
     * @param proposal the proposal
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void requestPass(Proposal proposal) 
            throws ReplicaIOException, ReplicaSerializationException {
        long nextDecree = ledger.lastActiveDecree() + 1;
        while (pendingProposals.containsKey(new Long(nextDecree))) {
            nextDecree++;
        }
        pendingProposals.put(new Long(nextDecree), proposal);
        PaxosMessage request =
            new PaxosMessage(PaxosMessage.PASS, nextDecree, null, null, proposal);
        transport.sendMessage(request);
    }
    
    /**
     * Process a clock tick generated by the protocol. <p>
     * 
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    public void processTick() throws ReplicaIOException, ReplicaSerializationException {
        if ((System.currentTimeMillis() - timestamp) > timeToPass) {
            deliver();
            findGaps();
            retryProposals();
        }
    }

    /**
     * Delivers all messages associated with decided decrees that have
     * not been delivered, and which delivery does not create gaps. <p> 
     * 
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void deliver() 
            throws ReplicaIOException, ReplicaSerializationException {
        while (ledger.isDecided(nextToDeliver)) {
            Proposal proposal = ledger.read(nextToDeliver);
            if (proposal != null) {
                Serializable message = proposal.getMessage();
                synchronized (messageQueue) {
                    messageQueue.addLast(message);
                    messageQueue.notify();
                }
                Proposal pendingProposal =
                    (Proposal) pendingProposals.remove(new Long(nextToDeliver));
                if (pendingProposal != null && !pendingProposal.equals(proposal)) {
                    requestPass(pendingProposal);
                }
            }
            nextToDeliver++;
        }
    }
    
    /**
     * Finds all gaps in the message sequence and sends a
     * <code>PaxosMessage.PASS</code> message for each gap. <p>
     * 
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void findGaps() 
            throws ReplicaIOException, ReplicaSerializationException {
        for (long i = nextToDeliver; i < ledger.lastDecidedDecree(); i++) {
            if (!ledger.isDecided(i)) {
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
     * @throws ReplicaSerializationException if a serialization error occurs.
     * @throws ReplicaIOException if an I/O error occurs.
     */
    private void retryProposals()
            throws ReplicaIOException, ReplicaSerializationException {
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
