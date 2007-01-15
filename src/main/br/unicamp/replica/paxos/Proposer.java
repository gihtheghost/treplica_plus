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

import br.unicamp.replica.ProcessId;
import br.unicamp.replica.common.Transport;


/**
 * This class implements the proposer abstraction of Paxos. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Proposer {
    
    protected Transport transport;
    protected Ledger ledger;
    protected HashMap ballots;
    
    /**
     * Creates a proposer that sends messages through the provided
     * transport and uses the provided ledger. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     */
    public Proposer(Transport transport, Ledger ledger) {
        this.transport = transport;
        this.ledger = ledger;
    }
    
    public void activate() {
        ballots = new HashMap();
        /* Search the ledger to discover all elections that need to be
         * started and start them
         */
        synchronized (ledger) {
            BallotNumber ballotNumber = ledger.generateNextBallotNumber();
            for (long i = ledger.firstUndecidedDecree();
                 i <= ledger.lastActiveDecree(); i++) {
                Ballot ballot = new Ballot();
                ballots.put(new Long(i), ballot);
                ledger.setLastTried(i, ballotNumber);
                Serializable proposal;
                /* Create ledger.isDecided */
                if (ledger.isActive(i)) {
                    proposal = null;
                } else {
                    proposal = null;
                }
                /* Send message */
            }
            ledger.setInactiveLastTried(ballotNumber);
            /* Send special next ballot message for all greater than last active */ 
        }
        /*
         * Start the timeout timer
         */
    }
    
    public void deactivate() {
        /*
         * Stop the timeout timer
         */
        ballots = null;
    }
    
    /**
     * Processes a leader election message received by the protocol. <p>
     * 
     * @param sender the sender.
     */
    public void processMessage(HashMap message, ProcessId sender) {
        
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
