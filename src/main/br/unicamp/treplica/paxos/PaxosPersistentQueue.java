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

import java.io.Serializable;
import java.util.LinkedList;

import br.unicamp.treplica.PersistentQueue;
import br.unicamp.treplica.PersistentStateHolder;
import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.Marshall;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.Transport;

/**
 * This class implements a persistent queue using the Paxos protocol. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class PaxosPersistentQueue implements PersistentQueue, ElectionClient {

    protected int roundtrip;
    private LinkedList messageQueue;
    protected Transport transport;
    protected Secretary secretary;
    protected Scribe scribe;
    protected Election election;
    protected Coordinator coordinator;
    protected Acceptor acceptor;
    protected Learner learner;
    
    /**
     * Creates a new Paxos persistent queue. <p> 
     * 
     * @param roundtrip the expected time for a response to a message to be
     *                  received, including processing, in milliseconds.
     * @param maxProcesses the maximum number of processes bound to this queue.
     * @param fast if this queue will use fast Paxos ballots.
     * @param transport the transport this queue will use to send messages.
     * @param directory the directory this queue will use for persistence.
     * @throws TreplicaIOException if an I/O error occurs.
     * @throws TreplicaSerializationException if a serialization error occurs.
     */
    public PaxosPersistentQueue(int roundtrip, int maxProcesses, boolean fast,
                                Transport transport, String directory)
            throws TreplicaIOException, TreplicaSerializationException {
        this.roundtrip = roundtrip;
        int classicMajority = (maxProcesses / 2) + 1;
        int fastMajority = maxProcesses - (maxProcesses / 4);
        System.out.println("Classic: " + classicMajority + " Fast: " + fastMajority);
        messageQueue = new LinkedList();
        this.transport = transport;
        secretary = new Secretary(transport, messageQueue);
        scribe = new DiskScribe(transport.getId(), directory);
        election = new Election(secretary, roundtrip, this);
        coordinator = new Coordinator(secretary, scribe, classicMajority,
                                      fastMajority, roundtrip, fast);
        acceptor = new Acceptor(secretary, scribe);
        learner = new Learner(secretary, scribe, maxProcesses, classicMajority,
                              fastMajority, 3 * roundtrip);
        Thread receiver = new Thread(new Receiver(), "Paxos Receiver Thread");
        receiver.setDaemon(true);
        receiver.start();
        Thread timer = new Thread(new Timer(), "Paxos Timer Thread");
        timer.setDaemon(true);
        timer.start();
    }
    
    /* (non-Javadoc)
     * @see PersistentQueue#bind(PersistentStateHolder)
     */
    public Serializable bind(PersistentStateHolder holder)
            throws TreplicaIOException, TreplicaSerializationException {
        return holder.takeCheckpoint();
    }
    
    /* (non-Javadoc)
     * @see PersistentQueue#getId()
     */
    public ProcessId getId() {
        return transport.getId(); 
    }
    
    /* (non-Javadoc)
     * @see PersistentQueue#sendMessage(Serializable)
     */
    public void sendMessage(Serializable message)
            throws TreplicaIOException, TreplicaSerializationException {
        byte[] sMessage = Marshall.marshall(message);
        synchronized (this) {
            learner.order(sMessage);
            secretary.flush(scribe);
        }
    }

    /* (non-Javadoc)
     * @see PersistentQueue#receiveMessage()
     */
    public Serializable receiveMessage() 
            throws TreplicaIOException, TreplicaSerializationException {
        synchronized (messageQueue) {
            if (messageQueue.size() == 0) {
                try {
                    messageQueue.wait();
                } catch (InterruptedException e) {
                }
            }
            byte[] sMessage = (byte[]) messageQueue.removeFirst();
            return Marshall.unmarshall(sMessage, sMessage.length);
        }
    }

    /* (non-Javadoc)
     * @see ElectionClient#leaderChange(ProcessId)
     */
    public void leaderChange(ProcessId newLeader)
            throws TreplicaIOException, TreplicaSerializationException {
        if (transport.getId().equals(newLeader)) {
            coordinator.activate();
        } else {
            coordinator.deactivate();
        }
    }

    /**
     * This class implements the message receiver for this persistent
     * queue. It listens to messages, receives them, and forwards them to
     * correct component. <p>
     */
    protected class Receiver implements Runnable {
        public void run() {
            while (true) {
                try {
                    Message message = transport.receiveMessage();
                    ProcessId sender = message.getSender();
                    PaxosMessage payload = (PaxosMessage) message.getPayload();
                    synchronized (PaxosPersistentQueue.this) {
                        switch (payload.getType()) {
                        case PaxosMessage.LEADER:
                            election.processMessage(sender);
                            break;
                        case PaxosMessage.PASS:
                        case PaxosMessage.LAST_VOTE:
                        case PaxosMessage.LAST_VOTE_INACTIVE:
                        case PaxosMessage.LARGER_BALLOT:
                            System.out.println("Received message: " + payload + " From: " + sender);
                            coordinator.processMessage(payload, sender);
                            break;
                        case PaxosMessage.NEXT_BALLOT:
                        case PaxosMessage.NEXT_BALLOT_INACTIVE:
                        case PaxosMessage.BEGIN_BALLOT:
                            System.out.println("Received message: " + payload + " From: " + sender);
                            acceptor.processMessage(payload, sender);
                            break;
                        case PaxosMessage.ANY:
                        case PaxosMessage.VOTED:
                        case PaxosMessage.SUCCESS:
                            System.out.println("Received message: " + payload + " From: " + sender);
                            learner.processMessage(payload, sender);
                            break;
                        }
                        secretary.flush(scribe);
                    }
                } catch (TreplicaException e) {
                    throw new RuntimeException(
                            "Exception in PaxosPersistentQueue message receiver thread. "
                            + "Thread stopped!", e);
                }
            }
        }
    }
    
    /**
     * This class implements the timer of the Paxos algorithm. <p>
     *
     * @author Gustavo Maciel Dias Vieira
     */
    protected class Timer implements Runnable {
        public void run() {
            while (true) {
                try {
                    Thread.sleep(roundtrip / 2);
                } catch (InterruptedException e) {
                }
                try {
                    synchronized (PaxosPersistentQueue.this) {
                        election.processTick();
                        coordinator.processTick();
                        learner.processTick();
                        secretary.flush(scribe);
                    }
                } catch (TreplicaException e) {
                    throw new RuntimeException(
                            "Exception in PaxosPersistentQueue timer thread. "
                            + "Thread stopped!", e);
                }
            }
        }
    }
    
}
