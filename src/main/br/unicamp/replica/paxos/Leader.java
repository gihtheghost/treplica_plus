/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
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

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.ReplicaException;
import br.unicamp.replica.common.Transport;


/**
 * This class implements a leader election service. This service is a
 * $\Omega$ failure detector. It just guarantees that exists a process p and
 * a time t such as after t all processes trust p. <p>
 * 
 * The current implementation uses a delta to indicate the interval between
 * leader I-am-alive messages. It detects (or misdetects) a leader crash
 * in delta milliseconds. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Leader  {
    
    protected Transport transport;
    protected int delta;
    protected ProcessId leader;
    protected long leaderTimestamp;
    protected Boolean monitor;

    /**
     * Creates a leader election service that sends messages through the
     * provided transport and has the provided delta. <p>
     * 
     * @param transport the transport to send messages.
     * @param delta the delta between I-am-alive messages in milliseconds.
     */
    public Leader(Transport transport, int delta) {
        this.transport = transport;
        this.delta = delta;
        monitor = new Boolean(true);
        leader = null;
        leaderTimestamp = System.currentTimeMillis();
        Thread tick = new Thread(new Tick());
        tick.setDaemon(true);
        tick.start();
    }
    
    /**
     * Return the current leader. <p>
     * 
     * @return the current leader; <code>null</code> if no leader is elected
     *         yet.
     */
    public ProcessId getLeader() {
        return leader;
    }

    /**
     * Processes a leader election message received by the protocol. <p>
     * 
     * @param message the message.
     * @param sender the sender.
     */
    public void processMessage(Serializable message, ProcessId sender) {
        synchronized (monitor) {
            if ((leader == null && sender.compareTo(transport.getId()) > 0)
                || (leader != null && sender.compareTo(leader) > 0)) {
                leader = sender;
            }
            if (sender.equals(leader)) {
                leaderTimestamp = System.currentTimeMillis();
            }
        }
    }
    
    protected class Tick implements Runnable {
        public void run() {
            while (true) {
                try {
                    try {
                        Thread.sleep(delta);
                    } catch (InterruptedException e) {
                    }
                    synchronized (monitor) {
                        if (transport.getId().equals(leader)) {
                            transport.sendMessage(leader);
                        } else if (leaderTimestamp <= (System.currentTimeMillis() - delta)) {
                            leader = transport.getId();
                        }
                    }
                } catch (ReplicaException e) {
                    throw new RuntimeException(
                            "Exception in Leader message receiver thread. "
                            + "Thread stopped!", e);
                }
            }
        }
    }
    
}
