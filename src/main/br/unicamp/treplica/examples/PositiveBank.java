/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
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

package br.unicamp.treplica.examples;

import java.io.Serializable;

import br.unicamp.treplica.Command;

public class PositiveBank implements Serializable {
    
    private static final long serialVersionUID = 1855888504826200733L;

    private int balance;
    
    public PositiveBank() {
        balance = 0;
    }

    public int getBalance() {
        return balance;
    }
    
    public void deposit(int amount) {
        if (amount >= 0) {
            balance += amount;
            System.out.println("Deposited: " + amount + " Balance: " + balance);
            synchronized (this) {
                    notifyAll();
            }

        } else {
            throw new NoYouDontException("Failed deposit: " + amount);
        }
    }
    
    public void withdraw(int amount) {
        if (amount >= 0 && balance - amount >= 0) {
            balance -= amount;
            System.out.println("Withdrawn: " + amount + " Balance: " + balance);
        } else {
            throw new NoYouDontException("Failed withdraw: " + amount);
        }
    }

    public class NoYouDontException extends RuntimeException {
        private static final long serialVersionUID = -7981519790371392230L;
        public NoYouDontException(String description) {
            super(description);
        }
    }

    protected abstract class BankCommand implements Command, Serializable {

        protected int amount;
        
        public BankCommand(int amount) {
            this.amount = amount;
        }
        
        public void executeOn(Object root) {
            executeOnBank((PositiveBank) root);
        }

        protected abstract void executeOnBank(PositiveBank bank)
                throws NoYouDontException;
    }

    
    public class DepositCommand extends BankCommand {
        private static final long serialVersionUID = -1043125873647840011L;

        public DepositCommand(int amount) {
            super(amount);
        }
        
        protected void executeOnBank(PositiveBank bank) {
            bank.deposit(amount);
        }
    }

    public class WithdrawCommand extends BankCommand {
        private static final long serialVersionUID = -1457861497463047072L;

        public WithdrawCommand(int amount) {
            super(amount);
        }
        
        protected void executeOnBank(PositiveBank bank) {
            bank.withdraw(amount);
        }
    }
}
