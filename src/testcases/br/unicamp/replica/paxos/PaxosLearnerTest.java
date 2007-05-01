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

import java.util.LinkedList;

import junit.framework.TestCase;
import br.unicamp.replica.ReplicaException;
import br.unicamp.replica.ReplicaIOException;
import br.unicamp.replica.ReplicaSerializationException;
import br.unicamp.replica.common.TestProcessId;
import br.unicamp.replica.common.TestTransport;
import br.unicamp.replica.common.Transport;

public class PaxosLearnerTest extends TestCase {

    protected void setUp() {
    }

    /*
     * Sends three success messages, the first for decree 0, then decrees
     * 2 and 1, out of order. Checks to see if the gaps are handled
     * correctly, then checks for duplicate success messages. 
     */
    public void testSuccess() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 1000);
        
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m =
            new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, p);
        learner.processMessage(m);
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        p = new Proposal(new TestProcessId(1), 2, new Integer(42));
        m = new PaxosMessage(PaxosMessage.SUCCESS, 2, null, null, p);
        learner.processMessage(m);
        assertTrue(l.isDecided(2));
        assertEquals(0, q.size());

        p = new Proposal(new TestProcessId(1), 3, new Integer(23));
        m = new PaxosMessage(PaxosMessage.SUCCESS, 1, null, null, p);
        learner.processMessage(m);
        assertEquals(p, l.read(1));
        assertNotNull(l.read(2));
        assertEquals(2, q.size());
        assertEquals(new Integer(23), q.removeFirst());
        assertEquals(new Integer(42), q.removeFirst());
        
        learner.processMessage(m);
        assertEquals(0, q.size());
    }
    
    /*
     * Sends a success with the null proposal, checks to see if the ledger is
     * updated and the message is ignored. 
     */
    public void testSuccessNullProposal() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 1000);
        
        PaxosMessage m =
            new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, null);
        learner.processMessage(m);
        assertTrue(l.isDecided(0));
        assertNull(l.read(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Sends a success message for decree 1, waits for a timeout and checks
     * if pass messages are sent for the gaps. 
     */
    public void testGapTimeout() throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 10);
        
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m =
            new PaxosMessage(PaxosMessage.SUCCESS, 1, null, null, p);
        learner.processMessage(m);
        assertTrue(l.isDecided(1));
        assertEquals(0, q.size());
        
        Thread.sleep(15);
        learner.processTick();
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertNull(m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the messages required to pass a proposal are sent. Sends a 
     * success message and sees if the proposal is delivered. Waits for a
     * timeout and checks that nothing else happened.
     */
    public void testPass() throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 10);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(new Integer(666), m.getProposal().getMessage());
        assertNull(m.getVote());

        m = new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, m.getProposal());
        learner.processMessage(m);
        assertTrue(l.isDecided(0));
        assertEquals(new Integer(666), l.read(0).getMessage());
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        Thread.sleep(15);
        learner.processTick();
        assertEquals(0, q.size());
        assertNull(t.receiveMessage());
    }
    
    /*
     * Tries to pass two proposals before any of the two is passed.
     */
    public void testDoublePass() throws ReplicaIOException, ReplicaSerializationException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 1000);

        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());

        learner.order(new Integer(42));
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(1, m.getDecreeNumber());
    }
    
    /*
     * Tries to pass a proposal, waits for a timeout and check if the messages
     * are sent again.
     */
    public void testPassTimeout() throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 10);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();

        Thread.sleep(15);
        learner.processTick();
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }

    /*
     * Tries to pass a proposal, checks if nothing happens before the timeout.
     */
    public void testPassEarlyTimeout() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 10);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());

        learner.processTick();
        assertNull(t.receiveMessage());
    }
    
    /*
     * Tries to pass a proposal at 0, activates decree 1, decides a different
     * proposal for decree 0, checks if a new message is sent requesting a
     * new decree number (2). Decides the wrong proposal at 2 before
     * deciding 1, checks if a new message is sent requesting a new decree
     * number (3).
     */
    public void testPassDecreeTaken1() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 1000);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        l.getNextBallot(1);
        Proposal otherP = new Proposal(new TestProcessId(1), 1, new Integer(42));
        m = new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, otherP);
        learner.processMessage(m);
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());

        m = new PaxosMessage(PaxosMessage.SUCCESS, 2, null, null, otherP);
        learner.processMessage(m);
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Tries to pass a proposal at 0, decides the null proposal for decree 0,
     * checks if a new message is sent requesting a new decree number (1).
     */
    public void testPassDecreeTaken2() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 1000);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        m = new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, null);
        learner.processMessage(m);
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }

    /*
     * Creates a ledger with two decided decrees (0 and 2) and a hole (1).
     * Checks if the timed deliver and resend are working.
     */
    public void testRestoredLedger() throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        Proposal p1 = new Proposal(new TestProcessId(1), 1, new Integer(666));
        Proposal p2 = new Proposal(new TestProcessId(2), 1, new Integer(42));
        l.write(0, p1);
        l.write(2, p2);
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 10);
        
        Thread.sleep(15);
        learner.processTick();
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertNull(m.getProposal());
        assertNull(m.getVote());
    }    
}
