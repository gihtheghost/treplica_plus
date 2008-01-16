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

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.paxos.BallotNumber;
import br.unicamp.treplica.paxos.Ledger;
import br.unicamp.treplica.paxos.Proposal;
import br.unicamp.treplica.paxos.TransientLedger;
import br.unicamp.treplica.paxos.Vote;

/**
 * This class implements a version of the Paxos ledger that registers the
 * changes that should be made persistent. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class LoggingLedger implements Ledger {

    private TransientLedger ledger;
    
    /**
     * Creates a new ledger. <p>
     * 
     * @param id this process id, used to create ballots.
     */
    public LoggingLedger(ProcessId id) {
        ledger = new TransientLedger(id);
    }

    /* (non-Javadoc)
     * @see Ledger#getLastTried(long)
     */
    public BallotNumber getLastTried(long decreeNumber) {
        return ledger.getLastTried(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#setLastTried(long, BallotNumber)
     */
    public void setLastTried(long decreeNumber, BallotNumber ballot) {
        ledger.setLastTried(decreeNumber, ballot);
    }

    /* (non-Javadoc)
     * @see Ledger#getInactiveLastTried()
     */
    public BallotNumber getInactiveLastTried() {
        return ledger.getInactiveLastTried();
    }
    
    /* (non-Javadoc)
     * @see Ledger#setInactiveLastTried(BallotNumber)
     */
    public void setInactiveLastTried(BallotNumber ballot) {
        ledger.setInactiveLastTried(ballot);
    }
    
    /* (non-Javadoc)
     * @see Ledger#getNextBallot(long)
     */
    public BallotNumber getNextBallot(long decreeNumber) {
        return ledger.getNextBallot(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#setNextBallot(long, BallotNumber)
     */
    public void setNextBallot(long decreeNumber, BallotNumber ballot) {
        ledger.setNextBallot(decreeNumber, ballot);
    }
    
    /* (non-Javadoc)
     * @see Ledger#getInactiveNextBallot()
     */
    public BallotNumber getInactiveNextBallot() {
        return ledger.getInactiveNextBallot();
    }
    
    /* (non-Javadoc)
     * @see Ledger#setInactiveNextBallot(BallotNumber)
     */
    public void setInactiveNextBallot(BallotNumber ballot) {
        ledger.setInactiveNextBallot(ballot);
    }
    
    /* (non-Javadoc)
     * @see Ledger#getPrevVote(long)
     */
    public Vote getPrevVote(long decreeNumber) {
        return ledger.getPrevVote(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#setPrevVote(long, Vote)
     */
    public void setPrevVote(long decreeNumber, Vote vote) {
        ledger.setPrevVote(decreeNumber, vote);
    }
    
    /* (non-Javadoc)
     * @see Ledger#read(long)
     */
    public Proposal read(long decreeNumber) {
        return ledger.read(decreeNumber);
    }

    /* (non-Javadoc)
     * @see Ledger#write(long, Proposal)
     */
    public void write(long decreeNumber, Proposal proposal) {
        ledger.write(decreeNumber, proposal);
    }
    
    /* (non-Javadoc)
     * @see Ledger#generateNextClassicBallotNumber()
     */
    public BallotNumber generateNextClassicBallotNumber() {
        return ledger.generateNextClassicBallotNumber();
    }
    
    /* (non-Javadoc)
     * @see Ledger#generateNextFastBallotNumber()
     */
    public BallotNumber generateNextFastBallotNumber() {
        return ledger.generateNextFastBallotNumber();
    }
    
    /* (non-Javadoc)
     * @see Ledger#ensureHigherBallotNumber(BallotNumber)
     */
    public void ensureHigherBallotNumber(BallotNumber ballot) {
        ledger.ensureHigherBallotNumber(ballot);
    }

    /* (non-Javadoc)
     * @see Ledger#lastActiveDecree()
     */
    public long lastActiveDecree() {
        return ledger.lastActiveDecree();
    }
    
    /* (non-Javadoc)
     * @see Ledger#firstUndecidedDecree()
     */
    public long firstUndecidedDecree() {
        return ledger.firstUndecidedDecree();
    }
    
    /* (non-Javadoc)
     * @see Ledger#lastDecidedDecree()
     */
    public long lastDecidedDecree() {
        return ledger.lastDecidedDecree();
    }

    /* (non-Javadoc)
     * @see Ledger#isActive(long)
     */
    public boolean isActive(long decreeNumber) {
        return ledger.isActive(decreeNumber);
    }
    
    /* (non-Javadoc)
     * @see Ledger#isDecided(long)
     */
    public boolean isDecided(long decreeNumber) {
        return ledger.isDecided(decreeNumber);
    }

}
