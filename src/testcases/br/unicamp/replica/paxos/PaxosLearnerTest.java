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

    public void testVotedCountingSameProposal() {
        LearnerBallot b = new LearnerBallot();
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));

        assertEquals(0, b.getWinningQuorum());
        b.registerVoted(new TestProcessId(2), p);
        assertEquals(1, b.getWinningQuorum());
        b.registerVoted(new TestProcessId(2), p);
        assertEquals(1, b.getWinningQuorum());
        b.registerVoted(new TestProcessId(3), p);
        assertEquals(2, b.getWinningQuorum());
        assertEquals(p, b.getWinningProposal());
    }

    public void testVotedCountingTwoProposals() {
        LearnerBallot b = new LearnerBallot();
        Proposal p1 = new Proposal(new TestProcessId(1), 1, new Integer(666));
        Proposal p2 = new Proposal(new TestProcessId(2), 1, new Integer(42));

        assertEquals(0, b.getWinningQuorum());
        b.registerVoted(new TestProcessId(2), p1);
        assertEquals(1, b.getWinningQuorum());
        assertEquals(p1, b.getWinningProposal());
        b.registerVoted(new TestProcessId(3), p2);
        assertEquals(1, b.getWinningQuorum());
        Proposal p = b.getWinningProposal();
        assertTrue(p.equals(p1) || p.equals(p2));
        assertEquals(p, b.getWinningProposal());
        b.registerVoted(new TestProcessId(4), p2);
        assertEquals(2, b.getWinningQuorum());
        assertEquals(p2, b.getWinningProposal());
    }
    
    /*
     * Counts voted messages and discover decrees are passed, the first for
     * decree 0, then decrees 2 and 1, out of order. Checks to see if the
     * gaps are handled correctly. 
     */
    public void testVotedClassic1() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 1000);

        BallotNumber ballot = l.generateNextClassicBallotNumber();
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m = 
            new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestProcessId(2));
        assertEquals(0, q.size());
        learner.processMessage(m, new TestProcessId(3));
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        ballot = l.generateNextClassicBallotNumber();
        p = new Proposal(new TestProcessId(1), 2, new Integer(42));
        m = new PaxosMessage(PaxosMessage.VOTED, 2, ballot, null, p);
        learner.processMessage(m, new TestProcessId(2));
        learner.processMessage(m, new TestProcessId(3));
        assertTrue(l.isDecided(2));
        assertEquals(0, q.size());

        ballot = l.generateNextClassicBallotNumber();
        p = new Proposal(new TestProcessId(1), 3, new Integer(23));
        m = new PaxosMessage(PaxosMessage.VOTED, 1, ballot, null, p);
        learner.processMessage(m, new TestProcessId(2));
        learner.processMessage(m, new TestProcessId(3));
        assertEquals(p, l.read(1));
        assertNotNull(l.read(2));
        assertEquals(2, q.size());
        assertEquals(new Integer(23), q.removeFirst());
        assertEquals(new Integer(42), q.removeFirst());
    }
    
    /*
     * Tests if voted messages are kept track correctly. Duplicated voted
     * messages are sent and should be properly ignored.
     */
    public void testVotedClassic2() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 1000);

        BallotNumber ballot = l.generateNextClassicBallotNumber();
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m = 
            new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestProcessId(2));
        learner.processMessage(m, new TestProcessId(2));
        assertEquals(0, q.size());

        learner.processMessage(new PaxosMessage(PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestProcessId(4));
        assertEquals(0, q.size());
        
        learner.processMessage(m, new TestProcessId(3));
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        learner.processMessage(new PaxosMessage(PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestProcessId(4));
        assertEquals(0, q.size());
    }
    
    /*
     * Tests if voted messages are kept track correctly for fast ballots.
     * Duplicated voted messages are sent and should be properly ignored.
     */
    public void testVotedFast() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 3, 4, 1000);

        BallotNumber ballot = l.generateNextFastBallotNumber();
        Proposal p1 = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m1 = 
            new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, p1);
        Proposal p2 = new Proposal(new TestProcessId(2), 1, new Integer(42));
        PaxosMessage m2 = 
            new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, p2);
        learner.processMessage(m1, new TestProcessId(3));
        learner.processMessage(m1, new TestProcessId(3));
        learner.processMessage(m1, new TestProcessId(3));
        assertEquals(0, q.size());

        learner.processMessage(m1, new TestProcessId(4));
        learner.processMessage(m1, new TestProcessId(5));
        learner.processMessage(m2, new TestProcessId(6));
        assertEquals(0, q.size());
        
        learner.processMessage(new PaxosMessage(PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestProcessId(4));
        assertEquals(0, q.size());
        
        learner.processMessage(m1, new TestProcessId(7));
        assertEquals(p1, l.read(0));
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        learner.processMessage(new PaxosMessage(PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestProcessId(4));
        assertEquals(0, q.size());
    }
    
    /*
     * Tracks voted messages with the null proposal, checks to see if the
     * ledger is updated and the message is ignored. 
     */
    public void testVotedClassicNullProposal() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 1000);
        
        BallotNumber ballot = l.generateNextClassicBallotNumber();
        PaxosMessage m = 
            new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestProcessId(2));
        learner.processMessage(m, new TestProcessId(3));
        assertTrue(l.isDecided(0));
        assertNull(l.read(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Tracks voted messages with the null proposal in a fast ballot, checks
     * to see if the ledger is updated and the message is ignored. 
     */
    public void testVotedFastNullProposal() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 1000);
        
        BallotNumber ballot = l.generateNextFastBallotNumber();
        PaxosMessage m = 
            new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestProcessId(2));
        learner.processMessage(m, new TestProcessId(3));
        assertFalse(l.isDecided(0));
        learner.processMessage(m, new TestProcessId(4));
        assertTrue(l.isDecided(0));
        assertNull(l.read(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Sends three success messages, the first for decree 0, then decrees
     * 2 and 1, out of order. Checks to see if the gaps are handled
     * correctly and a repeated message is ignored. 
     */
    public void testSuccess() throws ReplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 1000);
        
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m =
            new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, p);
        learner.processMessage(m, new TestProcessId(1));
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(new Integer(666), q.removeFirst());
        
        p = new Proposal(new TestProcessId(1), 2, new Integer(42));
        m = new PaxosMessage(PaxosMessage.SUCCESS, 2, null, null, p);
        learner.processMessage(m, new TestProcessId(1));
        assertTrue(l.isDecided(2));
        assertEquals(0, q.size());

        p = new Proposal(new TestProcessId(1), 3, new Integer(23));
        m = new PaxosMessage(PaxosMessage.SUCCESS, 1, null, null, p);
        learner.processMessage(m, new TestProcessId(1));
        assertEquals(p, l.read(1));
        assertNotNull(l.read(2));
        assertEquals(2, q.size());
        assertEquals(new Integer(23), q.removeFirst());
        assertEquals(new Integer(42), q.removeFirst());
        
        learner.processMessage(m, new TestProcessId(1));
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
        Learner learner = new Learner(t, l, q, 2, 3, 1000);
        
        PaxosMessage m =
            new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, null);
        learner.processMessage(m, new TestProcessId(1));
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
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
        Proposal p = new Proposal(new TestProcessId(1), 1, new Integer(666));
        PaxosMessage m =
            new PaxosMessage(PaxosMessage.SUCCESS, 1, null, null, p);
        learner.processMessage(m, new TestProcessId(1));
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
    public void testPassSuccess()
            throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(new Integer(666), m.getProposal().getMessage());
        assertNull(m.getVote());

        m = new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, m.getProposal());
        learner.processMessage(m, new TestProcessId(1));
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
     * Sees if the messages required to pass a proposal are sent. Sends  
     * voted messages for a classic ballot and sees if the proposal is
     * delivered. Waits for a timeout and checks that nothing else happened.
     */
    public void testPassClassicBallot()
            throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(new Integer(666), m.getProposal().getMessage());
        assertNull(m.getVote());

        BallotNumber ballot = l.generateNextClassicBallotNumber();
        m = new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, m.getProposal());    
        learner.processMessage(m, new TestProcessId(1));
        learner.processMessage(m, new TestProcessId(2));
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
     * Sees if the messages required to pass a proposal are sent. Sends  
     * voted messages for a fast ballot and sees if the proposal is
     * delivered. Waits for a timeout and checks that nothing else happened.
     */
    public void testPassFastBallot() 
            throws ReplicaException, InterruptedException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        LinkedList q = new LinkedList();
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(new Integer(666), m.getProposal().getMessage());
        assertNull(m.getVote());

        BallotNumber ballot = l.generateNextFastBallotNumber();
        m = new PaxosMessage(PaxosMessage.VOTED, 0, ballot, null, m.getProposal());    
        learner.processMessage(m, new TestProcessId(1));
        learner.processMessage(m, new TestProcessId(2));
        assertEquals(0, q.size());
        learner.processMessage(m, new TestProcessId(3));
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
        Learner learner = new Learner(t, l, q, 2, 3, 1000);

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
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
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
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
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
        Learner learner = new Learner(t, l, q, 2, 3, 1000);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        l.getNextBallot(1);
        Proposal otherP = new Proposal(new TestProcessId(1), 1, new Integer(42));
        m = new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, otherP);
        learner.processMessage(m, new TestProcessId(1));
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());

        m = new PaxosMessage(PaxosMessage.SUCCESS, 2, null, null, otherP);
        learner.processMessage(m, new TestProcessId(1));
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
        Learner learner = new Learner(t, l, q, 2, 3, 1000);
        
        learner.order(new Integer(666));
        PaxosMessage m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        m = new PaxosMessage(PaxosMessage.SUCCESS, 0, null, null, null);
        learner.processMessage(m, new TestProcessId(1));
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
        Learner learner = new Learner(t, l, q, 2, 3, 10);
        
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
