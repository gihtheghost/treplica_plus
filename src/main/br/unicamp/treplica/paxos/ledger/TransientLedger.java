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

package br.unicamp.treplica.paxos.ledger;

import java.io.Serializable;
import java.util.ArrayList;

import br.unicamp.treplica.paxos.BallotNumber;
import br.unicamp.treplica.paxos.Proposal;
import br.unicamp.treplica.paxos.Vote;

/**
 * This class implements a transient version of the Paxos ledger. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class TransientLedger implements Ledger {
    private static final long serialVersionUID = -4696672903888980180L;
    
    private int paxosId;
    private long nextBallotCounter;
    private ArrayList decrees;
    private BallotNumber inactiveLastTried;
    private BallotNumber inactiveNextBallot;
    private long lastActiveDecree;
    private long firstUndecidedDecree;
    private long lastDecidedDecree;
    
    /**
     * Creates a new ledger. <p>
     * 
     * @param paxosId the id of this Paxos instance, used to create ballots.
     */
    public TransientLedger(int paxosId) {
        this.paxosId = paxosId;
        nextBallotCounter = Ledger.FIRST_COUNTER;
        decrees = new ArrayList();
        inactiveLastTried = null;
        inactiveNextBallot = null;
        lastActiveDecree = NULL_COUNTER;
        firstUndecidedDecree = Ledger.FIRST_COUNTER;
        lastDecidedDecree = NULL_COUNTER;
    }

    
    /* (non-Javadoc)
     * @see Ledger#getPaxosId()
     */
    public int getPaxosId() {
        return paxosId;
    }

    /* (non-Javadoc)
     * @see Ledger#getLastTried(long)
     */
    public BallotNumber getLastTried(long decreeNumber) {
        BallotNumber ballot = inactiveLastTried;
        if (isActive(decreeNumber)) {
            ballot = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).lastTried;
        }
        return ballot;
    }
    
    /* (non-Javadoc)
     * @see Ledger#setLastTried(long, BallotNumber)
     */
    public void setLastTried(long decreeNumber, BallotNumber ballot) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.lastTried = ballot;
    }

    /* (non-Javadoc)
     * @see Ledger#getInactiveLastTried()
     */
    public BallotNumber getInactiveLastTried() {
        return inactiveLastTried;
    }
    
    /* (non-Javadoc)
     * @see Ledger#setInactiveLastTried(BallotNumber)
     */
    public void setInactiveLastTried(BallotNumber ballot) {
        inactiveLastTried = ballot;
    }
    
    /* (non-Javadoc)
     * @see Ledger#getNextBallot(long)
     */
    public BallotNumber getNextBallot(long decreeNumber) {
        BallotNumber ballot = inactiveNextBallot;
        if (isActive(decreeNumber)) {
            ballot = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).nextBallot;
        }
        return ballot;
    }
    
    /* (non-Javadoc)
     * @see Ledger#setNextBallot(long, BallotNumber)
     */
    public void setNextBallot(long decreeNumber, BallotNumber ballot) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.nextBallot = ballot;
    }
    
    /* (non-Javadoc)
     * @see Ledger#getInactiveNextBallot()
     */
    public BallotNumber getInactiveNextBallot() {
        return inactiveNextBallot;
    }
    
    /* (non-Javadoc)
     * @see Ledger#setInactiveNextBallot(BallotNumber)
     */
    public void setInactiveNextBallot(BallotNumber ballot) {
        inactiveNextBallot = ballot;
    }
    
    /* (non-Javadoc)
     * @see Ledger#getPrevVote(long)
     */
    public Vote getPrevVote(long decreeNumber) {
        Vote vote = null;
        if (isActive(decreeNumber)) {
            vote = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).prevVote;
        }
        return vote;
    }
    
    /* (non-Javadoc)
     * @see Ledger#setPrevVote(long, Vote)
     */
    public void setPrevVote(long decreeNumber, Vote vote) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.prevVote = vote;
    }
    
    /* (non-Javadoc)
     * @see Ledger#read(long)
     */
    public Proposal read(long decreeNumber) {
        Proposal proposal = null;
        if (isActive(decreeNumber)) {
            proposal = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).finalProposal;
        }
        return proposal;
    }

    /* (non-Javadoc)
     * @see Ledger#write(long, Proposal)
     */
    public void write(long decreeNumber, Proposal proposal) {
        activateDecree(decreeNumber);
        Decree decree = (Decree) decrees.get(decreeNumberToIndex(decreeNumber));
        decree.finalProposal = proposal;
        decree.isDecided = true;
        if (decreeNumber == firstUndecidedDecree) {
            firstUndecidedDecree++;
            while (isDecided(firstUndecidedDecree)) {
                firstUndecidedDecree++;
            }
        }
        if (decreeNumber > lastDecidedDecree) {
            lastDecidedDecree = decreeNumber;
        }
    }
    
    /* (non-Javadoc)
     * @see Ledger#generateNextClassicBallotNumber()
     */
    public BallotNumber generateNextClassicBallotNumber() {
        return new BallotNumber(paxosId, nextBallotCounter++);
    }
    
    /* (non-Javadoc)
     * @see Ledger#generateNextFastBallotNumber()
     */
    public BallotNumber generateNextFastBallotNumber() {
        return new BallotNumber(paxosId, nextBallotCounter++, true);
    }
    
    /* (non-Javadoc)
     * @see Ledger#ensureHigherBallotNumber(BallotNumber)
     */
    public void ensureHigherBallotNumber(BallotNumber ballot) {
        if (ballot.getCounter() >= nextBallotCounter) {
            nextBallotCounter = ballot.getCounter() + 1;
        }
    }

    /* (non-Javadoc)
     * @see Ledger#lastActiveDecree()
     */
    public long lastActiveDecree() {
        return lastActiveDecree;
    }
    
    /* (non-Javadoc)
     * @see Ledger#firstUndecidedDecree()
     */
    public long firstUndecidedDecree() {
        return firstUndecidedDecree;
    }
    
    /* (non-Javadoc)
     * @see Ledger#lastDecidedDecree()
     */
    public long lastDecidedDecree() {
        return lastDecidedDecree;
    }

    /* (non-Javadoc)
     * @see Ledger#isActive(long)
     */
    public boolean isActive(long decreeNumber) {
        int index = decreeNumberToIndex(decreeNumber);
        return index < decrees.size() && decrees.get(index) != null;
    }
    
    /* (non-Javadoc)
     * @see Ledger#isDecided(long)
     */
    public boolean isDecided(long decreeNumber) {
        boolean decided = false;
        if (isActive(decreeNumber)) {
            decided = ((Decree) decrees.get(decreeNumberToIndex(decreeNumber))).isDecided;
        }
        return decided;
    }
    
    /**
     * Activates a decree, initializing its data to values consistent with
     * previous promises. <p> 
     * 
     * @param decreeNumber the decree number.
     */
    private void activateDecree(long decreeNumber) {
        if (! isActive(decreeNumber)) {
            Decree decree = new Decree();
            decree.lastTried = inactiveLastTried;
            decree.nextBallot = inactiveNextBallot;
            decree.prevVote = null;
            decree.finalProposal = null;
            decree.isDecided = false;
            int index = decreeNumberToIndex(decreeNumber);
            for (int i = decrees.size(); i <= index; i++) {
                decrees.add(null);
            }
            decrees.set(index, decree);
            if (decreeNumber > lastActiveDecree) {
                lastActiveDecree = decreeNumber;
            }
        }
    }
    
    /**
     * Converts a decree number to the index in local data structure used
     * to store it. <p>
     *   
     * @param decreeNumber the decree number.
     * @return the index in local data structure used to store a decree.
     */
    private int decreeNumberToIndex(long decreeNumber) {
        return (int) decreeNumber;
    }
    
    /**
     * This class holds the data for a decree. <p>
     */
    protected class Decree implements Serializable {
        private static final long serialVersionUID = -5274189340573380319L;
        protected BallotNumber lastTried;
        protected BallotNumber nextBallot;
        protected Vote prevVote;
        protected Proposal finalProposal;
        protected boolean isDecided;
    }
}
