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
import java.util.LinkedList;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.TransportId;
import br.unicamp.treplica.common.TestTransportId;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.paxos.ledger.Ledger;

public class PaxosLearnerTest extends TestCase {

    private static byte[] APP_MESSAGE_1 = {23};
    private static byte[] APP_MESSAGE_2 = {42};
    private static byte[] APP_MESSAGE_3 = {69};
    private static byte[][] APP_MESSAGES_1 = {APP_MESSAGE_1};
    private static byte[][] APP_MESSAGES_2 = {APP_MESSAGE_2};
    private static byte[][] APP_MESSAGES_3 = {APP_MESSAGE_3};
    
    private TestTransport t;
    private LinkedList q;
    private Secretary s;
    private Ledger l;
    
    protected void setUp() {
        t = new TestTransport();
        q = new LinkedList();
        s = new Secretary(new TestScribe(10), t, q);
        l = s.getLedger();
    }

    public void testVotedCountingSameProposal() {
        LearnerBallot b = new LearnerBallot();
        Proposal p = new Proposal(1, APP_MESSAGES_1);

        assertEquals(0, b.receivedVotes());
        assertEquals(0, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(2), p);
        assertEquals(1, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(2), p);
        assertEquals(1, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(3), p);
        assertEquals(2, b.receivedVotes());
        assertEquals(2, b.getWinningQuorum());
        assertEquals(p, b.getWinningProposal());
    }

    public void testVotedCountingSameNullProposal() {
        LearnerBallot b = new LearnerBallot();

        assertEquals(0, b.receivedVotes());
        assertEquals(0, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(2), null);
        assertEquals(1, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(2), null);
        assertEquals(1, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(3), null);
        assertEquals(2, b.receivedVotes());
        assertEquals(2, b.getWinningQuorum());
        assertNull(b.getWinningProposal());
    }

    public void testVotedCountingTwoProposals() {
        LearnerBallot b = new LearnerBallot();
        Proposal p1 = new Proposal(1, APP_MESSAGES_1);
        Proposal p2 = new Proposal(2, APP_MESSAGES_2);

        assertEquals(0, b.receivedVotes());
        assertEquals(0, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(2), p1);
        assertEquals(1, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        assertEquals(p1, b.getWinningProposal());
        b.registerVoted(new TestTransportId(3), p2);
        assertEquals(2, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        Proposal p = b.getWinningProposal();
        assertTrue(p.equals(p1) || p.equals(p2));
        assertEquals(p, b.getWinningProposal());
        b.registerVoted(new TestTransportId(4), p2);
        assertEquals(3, b.receivedVotes());
        assertEquals(2, b.getWinningQuorum());
        assertEquals(p2, b.getWinningProposal());
    }
    
    public void testVotedCountingTwoProposalsWithNull() {
        LearnerBallot b = new LearnerBallot();
        Proposal p1 = new Proposal(1, APP_MESSAGES_1);

        assertEquals(0, b.receivedVotes());
        assertEquals(0, b.getWinningQuorum());
        b.registerVoted(new TestTransportId(2), p1);
        assertEquals(1, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        assertEquals(p1, b.getWinningProposal());
        b.registerVoted(new TestTransportId(3), null);
        assertEquals(2, b.receivedVotes());
        assertEquals(1, b.getWinningQuorum());
        Proposal p = b.getWinningProposal();
        assertTrue(p == null || p.equals(p1));
        assertEquals(p, b.getWinningProposal());
        b.registerVoted(new TestTransportId(4), null);
        assertEquals(3, b.receivedVotes());
        assertEquals(2, b.getWinningQuorum());
        assertEquals(null, b.getWinningProposal());
    }
    
    /*
     * Counts voted messages and discover decrees are passed for classic
     * ballots. The first for decree 0, then decrees 2 and 1, out of order.
     * Checks to see if the gaps are handled correctly. 
     */
    public void testVotedClassic1() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        BallotNumber ballot = l.generateNextClassicBallotNumber();
        Proposal p = new Proposal(1, APP_MESSAGES_1);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(2));
        s.synchronousFlush();
        assertEquals(0, q.size());
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        ballot = l.generateNextClassicBallotNumber();
        p = new Proposal(2, APP_MESSAGES_2);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 2, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(2, null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(2, null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertTrue(l.isDecided(2));
        assertEquals(0, q.size());

        ballot = l.generateNextClassicBallotNumber();
        p = new Proposal(3, APP_MESSAGES_3);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 1, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 1, ballot, null,
                             new Proposal(3, null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 1, ballot, null,
                             new Proposal(3, null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertEquals(p, l.read(1));
        assertNotNull(l.read(2));
        assertEquals(2, q.size());
        assertEquals(APP_MESSAGE_3[0], ((byte[]) q.removeFirst())[0]);
        assertEquals(APP_MESSAGE_2[0], ((byte[]) q.removeFirst())[0]);
    }
    
    /*
     * Counts voted messages and discover decrees are passed for fast
     * ballots. The first for decree 0, then decrees 2 and 1, out of order.
     * Checks to see if the gaps are handled correctly. 
     */
    public void testVotedFast1() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        BallotNumber ballot = l.generateNextFastBallotNumber();
        Proposal p = new Proposal(1, APP_MESSAGES_1);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(2));
        s.synchronousFlush();
        assertEquals(0, q.size());
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        ballot = l.generateNextFastBallotNumber();
        p = new Proposal(2, APP_MESSAGES_2);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 2, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(1, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(2, null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(2, null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(2, null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertTrue(l.isDecided(2));
        assertEquals(0, q.size());

        ballot = l.generateNextFastBallotNumber();
        p = new Proposal(3, APP_MESSAGES_3);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 1, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(1, PaxosMessage.VOTED, 1, ballot, null, 
                             new Proposal(3, null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 1, ballot, null, 
                             new Proposal(3, null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 1, ballot, null, 
                             new Proposal(3, null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertEquals(p, l.read(1));
        assertNotNull(l.read(2));
        assertEquals(2, q.size());
        assertEquals(APP_MESSAGE_3[0], ((byte[]) q.removeFirst())[0]);
        assertEquals(APP_MESSAGE_2[0], ((byte[]) q.removeFirst())[0]);
    }
    
    /*
     * Tests if voted messages are kept track correctly for classic ballots.
     * Duplicated voted messages are sent and should be properly ignored.
     */
    public void testVotedClassic2() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        BallotNumber ballot = l.generateNextClassicBallotNumber();
        Proposal p = new Proposal(1, APP_MESSAGES_1);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(2));
        learner.processMessage(m, new TestTransportId(2));
        s.synchronousFlush();
        assertEquals(0, q.size());

        learner.processMessage(new PaxosMessage(4, PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestTransportId(4));
        s.synchronousFlush();
        assertEquals(0, q.size());
        
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        learner.processMessage(new PaxosMessage(4, PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestTransportId(4));
        s.synchronousFlush();
        assertEquals(0, q.size());
    }
    
    /*
     * Tests if voted messages are kept track correctly for fast ballots.
     * Duplicated voted messages are sent and should be properly ignored.
     */
    public void testVotedFast2() throws TreplicaException {
        Learner learner = new Learner(s, 5, 3, 4, 1000);

        BallotNumber ballot = l.generateNextFastBallotNumber();
        Proposal p1 = new Proposal(1, APP_MESSAGES_1);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p1);
        learner.processMessage(m, new TestTransportId(1));
        Proposal p2 = new Proposal(2, APP_MESSAGES_2);
        m = new PaxosMessage(2, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p2);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(3));
        learner.processMessage(m, new TestTransportId(3));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertEquals(0, q.size());

        m = new PaxosMessage(4, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(4));
        m = new PaxosMessage(5, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(5));
        m = new PaxosMessage(6, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(2, null));
        learner.processMessage(m, new TestTransportId(6));
        s.synchronousFlush();
        assertEquals(0, q.size());
        
        learner.processMessage(new PaxosMessage(4, PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestTransportId(4));
        s.synchronousFlush();
        assertEquals(0, q.size());
        
        m = new PaxosMessage(7, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        learner.processMessage(m, new TestTransportId(7));
        s.synchronousFlush();
        assertEquals(p1, l.read(0));
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        learner.processMessage(new PaxosMessage(4, PaxosMessage.VOTED, 0,
                l.generateNextClassicBallotNumber(), null, null), new TestTransportId(4));
        s.synchronousFlush();
        assertEquals(0, q.size());
    }
    
    /*
     * Tracks voted messages with the null proposal, checks to see if the
     * ledger is updated and the message is ignored. 
     */
    public void testVotedClassicNullProposal() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        BallotNumber ballot = l.generateNextClassicBallotNumber();
        PaxosMessage m = 
            new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertNull(l.read(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Tracks voted messages with the null proposal in a fast ballot, checks
     * to see if the ledger is updated and the message is ignored. 
     */
    public void testVotedFastNullProposal() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        BallotNumber ballot = l.generateNextFastBallotNumber();
        PaxosMessage m = 
            new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertFalse(l.isDecided(0));
        learner.processMessage(m, new TestTransportId(4));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertNull(l.read(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Counts voted messages and discovers a collision. Checks to see if 
     * nothing is done about it. 
     */
    public void testVotedFastCollision() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        BallotNumber ballot = l.generateNextFastBallotNumber();
        Proposal p1 = new Proposal(1, APP_MESSAGES_1);
        Proposal p2 = new Proposal(2, APP_MESSAGES_2);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p1);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p2);
        learner.processMessage(m, new TestTransportId(2));
        PaxosMessage m1 = 
            new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(1, null));
        PaxosMessage m2 = 
            new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null,
                             new Proposal(2, null));
        learner.processMessage(m1, new TestTransportId(1));
        learner.processMessage(m2, new TestTransportId(2));
        s.synchronousFlush();
        assertNull(t.popMemory());
    }

    /*
     * Processes voted messages for proposals this learner knows nothing about. 
     */
    public void testVotedClassicUnknownProposal() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        TransportId id = new TestTransportId(1);
        BallotNumber ballot = l.generateNextClassicBallotNumber();
        Proposal p = new Proposal(23, null);
        PaxosMessage m = 
            new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertFalse(l.isDecided(0));
        assertEquals(0, q.size());
        
        p = new Proposal(23, APP_MESSAGES_1);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p);
        learner.processMessage(m, id);
        for (byte i = 0; i < 12; i++) {
            p = new Proposal(i, new byte[][] {{i}});
            m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, i + 1, ballot, null, p);
            learner.processMessage(m, id);
        }
        p = new Proposal(23, null);
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertFalse(l.isDecided(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Processes voted messages in a fast ballot for proposals this learner
     * knows nothing about. 
     */
    public void testVotedFastUnknownProposal() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        TransportId id = new TestTransportId(1);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        Proposal p = new Proposal(23, null);
        PaxosMessage m = 
            new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(3));
        m = new PaxosMessage(4, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(4));
        s.synchronousFlush();
        assertFalse(l.isDecided(0));
        assertEquals(0, q.size());
        
        p = new Proposal(23, APP_MESSAGES_1);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, p);
        learner.processMessage(m, id);
        for (byte i = 0; i < 12; i++) {
            p = new Proposal(i, new byte[][] {{i}});
            m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, i + 1, ballot, null, p);
            learner.processMessage(m, id);
        }
        p = new Proposal(23, null);
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(3));
        m = new PaxosMessage(4, PaxosMessage.VOTED, 0, ballot, null, p);
        learner.processMessage(m, new TestTransportId(4));
        s.synchronousFlush();
        assertFalse(l.isDecided(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Sends three success messages, the first for decree 0, then decrees
     * 2 and 1, out of order. Checks to see if the gaps are handled
     * correctly and a repeated message is ignored. 
     */
    public void testSuccess() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        Proposal p = new Proposal(1, APP_MESSAGES_1);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, p);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertEquals(p, l.read(0));
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        p = new Proposal(2, APP_MESSAGES_2);
        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 2, null, null, p);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertTrue(l.isDecided(2));
        assertEquals(0, q.size());

        p = new Proposal(3, APP_MESSAGES_3);
        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 1, null, null, p);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertEquals(p, l.read(1));
        assertNotNull(l.read(2));
        assertEquals(2, q.size());
        assertEquals(APP_MESSAGE_3[0], ((byte[]) q.removeFirst())[0]);
        assertEquals(APP_MESSAGE_2[0], ((byte[]) q.removeFirst())[0]);
        
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertEquals(0, q.size());
    }
    
    /*
     * Sends a success with the null proposal, checks to see if the ledger is
     * updated and the message is ignored. 
     */
    public void testSuccessNullProposal() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, null);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertNull(l.read(0));
        assertEquals(0, q.size());
    }
    
    /*
     * Sends a success message for decree 1, waits for a timeout and checks
     * if pass messages are sent for the gaps. 
     */
    public void testGapTimeout() throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        Proposal p = new Proposal(1, APP_MESSAGES_1);
        PaxosMessage m =
            new PaxosMessage(1, PaxosMessage.SUCCESS, 1, null, null, p);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertTrue(l.isDecided(1));
        assertEquals(0, q.size());
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertNull(m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent for a
     * classic ballot. Sends a success message and sees if the proposal is
     * delivered. Waits for a timeout and checks that nothing else happened.
     */
    public void testOrderSuccessClassic()
            throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());

        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, m.getProposal());
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertEquals(APP_MESSAGE_1[0], l.read(0).getMessages()[0][0]);
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        assertEquals(0, q.size());
        assertNull(t.popMemory());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent for a
     * fast ballot. Sends a success message and sees if the proposal is
     * delivered. Waits for a timeout and checks that nothing else happened.
     * 
     * FIXME: This case can't happen in practice because an acceptor will
     * never send a SUCCESS message. 
     */
    public void testOrderSuccessFast()
            throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0, 
                                          ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(ballot, m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());

        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, m.getProposal());
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertEquals(APP_MESSAGE_1[0], l.read(0).getMessages()[0][0]);
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        assertEquals(0, q.size());
        assertNull(t.popMemory());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent for a
     * classic ballot. Sends voted messages for a classic ballot and sees
     * if the proposal is delivered. Waits for a timeout and checks that
     * nothing else happened.
     */
    public void testOrderClassicBallot()
            throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());

        Proposal p = m.getProposal();
        BallotNumber ballot = l.generateNextClassicBallotNumber();
        m = new PaxosMessage(s.getPaxosId(), PaxosMessage.BEGIN_BALLOT, 0, 
                             ballot, null, p);
        learner.processMessage(m, t.getId());
        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(p.getId(), null));    
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(p.getId(), null));    
        learner.processMessage(m, new TestTransportId(2));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertEquals(APP_MESSAGE_1[0], l.read(0).getMessages()[0][0]);
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        assertEquals(0, q.size());
        assertNull(t.popMemory());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent for a
     * fast ballot. Sends voted messages for a fast ballot and sees if the
     * proposal is delivered. Waits for a timeout and checks that nothing
     * else happened.
     */
    public void testOrderFastBallot() 
            throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                                          ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(ballot, m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());
        learner.processMessage(m, t.getId());

        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null,     
                             new Proposal(m.getProposal().getId(), null));    
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null,     
                             new Proposal(m.getProposal().getId(), null));    
        learner.processMessage(m, new TestTransportId(2));
        s.synchronousFlush();
        assertEquals(0, q.size());
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertTrue(l.isDecided(0));
        assertEquals(APP_MESSAGE_1[0], l.read(0).getMessages()[0][0]);
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        assertEquals(0, q.size());
        assertNull(t.popMemory());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent after a
     * correct choice of classic or fast ballots. In this case no
     * ANY message was received.
     */
    public void testOrderFastOrClassic1() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent after a
     * correct choice of classic or fast ballots. In this case an appropriate
     * ANY message was received.
     */
    public void testOrderFastOrClassic2() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                                          ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(ballot, m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent after a
     * correct choice of classic or fast ballots. In this case an ANY message
     * was received but only to a future decree.
     */
    public void testOrderFastOrClassic3() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 10,
                ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent after a
     * correct choice of classic or fast ballots. In this case the ANY message
     * received contains a smaller ballot that the next ballot inactive.
     */
    public void testOrderFastOrClassic4() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        l.setInactiveNextBallot(l.generateNextFastBallotNumber());
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the messages required to order a proposal are sent after a
     * correct choice of classic or fast ballots. In this case if two ANY
     * messages are received, only the one with the larger ballot should
     * count.
     */
    public void testOrderFastOrClassic5() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot1 = l.generateNextFastBallotNumber();
        BallotNumber ballot2 = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot2, null, null);
        learner.processMessage(m, t.getId());
        m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot1, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(ballot2, m.getBallotNumber());
        assertEquals(APP_MESSAGE_1[0], m.getProposal().getMessages()[0][0]);
        assertNull(m.getVote());
    }
    
    /*
     * Tries to order two proposals before any of the two is delivered for a
     * classic ballot.
     */
    public void testDoubleOrderClassic()
            throws TreplicaIOException, TreplicaSerializationException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());

        learner.order(APP_MESSAGE_2);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(1, m.getDecreeNumber());
    }
    
    /*
     * Tries to order two proposals before any of the two is delivered for a
     * fast ballot.
     */
    public void testDoubleOrderFast()
            throws TreplicaIOException, TreplicaSerializationException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot, null, null);
        learner.processMessage(m, t.getId());

        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());

        learner.order(APP_MESSAGE_2);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(1, m.getDecreeNumber());
    }
    
    /*
     * Tries to order a proposal in a classic ballot, waits for a timeout
     * and checks if the messages are sent again.
     */
    public void testOrderTimeoutClassic() 
            throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();

        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }

    /*
     * Tries to order a proposal in a fast ballot, waits for a timeout
     * and checks if a PASS message is sent.
     */
    public void testOrderTimeoutFast() 
            throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();

        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Tries to order a proposal in a classic ballot, checks if nothing
     * happens before the timeout.
     */
    public void testOrderEarlyTimeoutClassic() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());

        learner.processTick();
        s.synchronousFlush();
        assertNull(t.popMemory());
    }
    
    /*
     * Tries to order a proposal in a fast ballot, checks if nothing
     * happens before the timeout.
     */
    public void testOrderEarlyTimeoutFast() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                                          ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());

        learner.processTick();
        s.synchronousFlush();
        assertNull(t.popMemory());
    }
    
    /*
     * Tries to order a proposal as decree 0 in a classic ballot. Receives a
     * success message for decree 1, waits for a timeout and checks if only
     * the gap timeout fires. 
     */
    public void testOrderAndGapTimeout() throws TreplicaException, InterruptedException {
        Learner learner = new Learner(s, 3, 2, 3, 10);

        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        Proposal p = m.getProposal();

        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 1, null, null,
                             new Proposal(1, APP_MESSAGES_2));
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertTrue(l.isDecided(1));
        assertEquals(0, q.size());
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
        assertNull(t.popMemory());
    }

    /*
     * Tries to order a proposal at 0, activates decree 1, decides a different
     * proposal for decree 0, checks if a new message is sent requesting a
     * new decree number (2). Decides the wrong proposal at 2 before
     * deciding 1, checks if a new message is sent requesting a new decree
     * number (3).
     */
    public void testOrderDecreeTakenClassic1() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        l.setNextBallot(1, null);
        Proposal otherP = new Proposal(1, APP_MESSAGES_2);
        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, otherP);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());

        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 2, null, null, otherP);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Tries to order a proposal at 0, activates decree 1, decides a different
     * proposal for decree 0, checks if a new message is sent requesting a
     * new decree number (2). Decides the wrong proposal at 2 before
     * deciding 1, checks if a new message is sent requesting a new decree
     * number (3).
     */
    public void testOrderDecreeTakenFast1() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        l.setNextBallot(1, null);
        Proposal otherP = new Proposal(1, APP_MESSAGES_2);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, otherP);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertEquals(ballot, m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());

        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 2, ballot, null, otherP);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(1, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 2, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertEquals(ballot, m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Tries to order a proposal at 0, decides the null proposal for decree 0,
     * checks if a new message is sent requesting a new decree number (1).
     */
    public void testOrderDecreeTakenClassic2() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, null);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }

    /*
     * Tries to order a proposal at 0, decides the null proposal for decree 0,
     * checks if a new message is sent requesting a new decree number (1).
     */
    public void testOrderDecreeTakenFast2() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                                          ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        
        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, null);
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertEquals(ballot, m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
    }
    
    /*
     * Sees if the PASS message is sent if a leaner discovers a collision
     * for a proposal it created. A collision can only happen in a fast
     * ballot.
     */
    public void testOrderCollisionFast() throws TreplicaException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                ballot, null, null);
        learner.processMessage(m, t.getId());
        
        learner.order(APP_MESSAGE_1);
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        Proposal p = m.getProposal();
        learner.processMessage(m, t.getId());

        PaxosMessage m1 =
            new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null,
                             new Proposal(p.getId(), null));    
        PaxosMessage m2 =
            new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, null);    
        learner.processMessage(m1, new TestTransportId(1));
        s.synchronousFlush();
        assertNull(t.popMemory());
        learner.processMessage(m2, new TestTransportId(2));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertEquals(p, m.getProposal());
        assertNull(m.getVote());
        
        assertEquals(0, q.size());
        assertNull(t.popMemory());
    }
    
    /*
     * Tests is an order call fails fast with NullPointerException. 
     */
    public void testOrderNull() {
        Learner learner = new Learner(s, 3, 2, 3, 10);
        try {
            learner.order(null);
            fail("NullPointerException expected");
        } catch (NullPointerException e) {
        }
    }
    
    /*
     * Creates a ledger with two decided decrees (0 and 2) and a hole (1).
     * Checks if the timed deliver and resend are working.
     */
    public void testRestoredLedger() throws TreplicaException, InterruptedException {
        Proposal p1 = new Proposal(1, APP_MESSAGES_1);
        Proposal p2 = new Proposal(2, APP_MESSAGES_2);
        l.write(0, p1);
        l.write(2, p2);
        Learner learner = new Learner(s, 3, 2, 3, 10);
        
        Thread.sleep(15);
        learner.processTick();
        s.synchronousFlush();
        assertEquals(1, q.size());
        assertEquals(APP_MESSAGE_1[0], ((byte[]) q.removeFirst())[0]);
        
        PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertNull(m.getProposal());
        assertNull(m.getVote());
    }    
    
    /*
     * Tries to order 3 messages before any of them is delivered for a
     * classic ballot. The 3rd message should wait until any of the
     * 2 first is delivered to start.
     */
    public void testCongestionClassic()
            throws TreplicaIOException, TreplicaSerializationException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        learner.order(new byte[] {0});
        learner.order(new byte[] {1});
        s.synchronousFlush();
        ArrayList proposals = new ArrayList(); 
        for (int i = 0; i < 2; i++) {
            PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
            assertEquals(PaxosMessage.PASS, m.getType());
            assertEquals(i, m.getDecreeNumber());
            assertEquals(i, m.getProposal().getMessages()[0][0]);
            proposals.add(m.getProposal());
        }

        learner.order(new byte[] {2});
        s.synchronousFlush();
        assertNull(t.popMemory());
        
        PaxosMessage m = new PaxosMessage(1, PaxosMessage.SUCCESS, 1, null, null,
                                          (Proposal) proposals.get(1));
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        assertNull(t.popMemory());
        
        Proposal otherP = new Proposal(1, APP_MESSAGES_1);
        m = new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null, otherP);
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(2, m.getDecreeNumber());
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertEquals(2, m.getProposal().getMessages()[0][0]);
    }
    
    /*
     * Tries to order 3 messages before any of them is delivered for a
     * fast ballot. The 3rd message should wait until any of the
     * 2 first is delivered to start.
     */
    public void testCongestionFast()
            throws TreplicaIOException, TreplicaSerializationException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                                          ballot, null, null);
        learner.processMessage(m, t.getId());

        learner.order(new byte[] {0});
        learner.order(new byte[] {1});
        s.synchronousFlush();
        ArrayList proposals = new ArrayList(); 
        for (int i = 0; i < 2; i++) {
            m = (PaxosMessage) t.popMemory().getPayload();
            assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
            assertEquals(i, m.getDecreeNumber());
            assertEquals(i, m.getProposal().getMessages()[0][0]);
            proposals.add(m.getProposal());
            learner.processMessage(m, t.getId());
        }

        learner.order(new byte[] {2});
        s.synchronousFlush();
        assertNull(t.popMemory());

        Proposal p = (Proposal) proposals.get(1);
        m = new PaxosMessage(1, PaxosMessage.VOTED, 1, ballot, null,
                             new Proposal(p.getId(), null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 1, ballot, null,
                             new Proposal(p.getId(), null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 1, ballot, null,
                             new Proposal(p.getId(), null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        assertNull(t.popMemory());

        Proposal otherP = new Proposal(1, APP_MESSAGES_1);
        m = new PaxosMessage(1, PaxosMessage.BEGIN_BALLOT, 0, ballot, null, otherP);
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null, 
                             new Proposal(otherP.getId(), null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(2, m.getDecreeNumber());
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertEquals(2, m.getProposal().getMessages()[0][0]);
    }

    /*
     * Tries to order 4 messages before any of them is delivered for a
     * classic ballot. The 3rd and 4th messages should be combined in the
     * same proposal.
     */
    public void testSegmentClassic()
            throws TreplicaIOException, TreplicaSerializationException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);

        learner.order(new byte[] {0});
        learner.order(new byte[] {1});
        s.synchronousFlush();
        ArrayList proposals = new ArrayList(); 
        for (int i = 0; i < 2; i++) {
            PaxosMessage m = (PaxosMessage) t.popMemory().getPayload();
            assertEquals(PaxosMessage.PASS, m.getType());
            assertEquals(i, m.getDecreeNumber());
            assertEquals(i, m.getProposal().getMessages()[0][0]);
            proposals.add(m.getProposal());
        }

        learner.order(new byte[] {2});
        learner.order(new byte[] {3});
        s.synchronousFlush();
        assertNull(t.popMemory());
        
        PaxosMessage m = new PaxosMessage(1, PaxosMessage.SUCCESS, 0, null, null,
                                          (Proposal) proposals.get(0));
        learner.processMessage(m, new TestTransportId(1));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertEquals(2, m.getProposal().getMessages()[0][0]);
        assertEquals(3, m.getProposal().getMessages()[1][0]);
    }
    
    /*
     * Tries to order 4 messages before any of them is delivered for a
     * fast ballot. The 3rd and 4th messages should be combined in the
     * same proposal.
     */
    public void testSegmentFast()
            throws TreplicaIOException, TreplicaSerializationException {
        Learner learner = new Learner(s, 3, 2, 3, 1000);
        BallotNumber ballot = l.generateNextFastBallotNumber();
        
        PaxosMessage m = new PaxosMessage(s.getPaxosId(), PaxosMessage.ANY, 0,
                                          ballot, null, null);
        learner.processMessage(m, t.getId());

        learner.order(new byte[] {0});
        learner.order(new byte[] {1});
        s.synchronousFlush();
        ArrayList proposals = new ArrayList(); 
        for (int i = 0; i < 2; i++) {
            m = (PaxosMessage) t.popMemory().getPayload();
            assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
            assertEquals(i, m.getDecreeNumber());
            assertEquals(i, m.getProposal().getMessages()[0][0]);
            proposals.add(m.getProposal());
            learner.processMessage(m, t.getId());
        }

        learner.order(new byte[] {2});
        learner.order(new byte[] {3});
        s.synchronousFlush();
        assertNull(t.popMemory());

        Proposal p = (Proposal) proposals.get(0);
        m = new PaxosMessage(1, PaxosMessage.VOTED, 0, ballot, null,
                             new Proposal(p.getId(), null));
        learner.processMessage(m, new TestTransportId(1));
        m = new PaxosMessage(2, PaxosMessage.VOTED, 0, ballot, null,
                             new Proposal(p.getId(), null));
        learner.processMessage(m, new TestTransportId(2));
        m = new PaxosMessage(3, PaxosMessage.VOTED, 0, ballot, null,
                             new Proposal(p.getId(), null));
        learner.processMessage(m, new TestTransportId(3));
        s.synchronousFlush();
        m = (PaxosMessage) t.popMemory().getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertEquals(2, m.getProposal().getMessages()[0][0]);
        assertEquals(3, m.getProposal().getMessages()[1][0]);
    }

}
