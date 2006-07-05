/*
 * Copyright (C) 2006 Gustavo Maciel Dias Vieira
 * This file is distributed with the same license of prevayler.
 */

package prevaylerexperiments;

import java.io.Serializable;

import prevalence.Transaction;

public class PositiveBank implements Serializable {
    
    private static final long serialVersionUID = 1855888504826200733L;

    private int _balance;
    
    public PositiveBank() {
        _balance = 0;
    }

    public int getBalance() {
        return _balance;
    }
    
    public void deposit(int amount) {
        if (amount >= 0) {
            _balance += amount;
            System.out.println("Deposited: " + amount + " Balance: " + _balance);
            synchronized (this) {
                    notifyAll();
            }

        } else {
            throw new NoYouDontException("Failed deposit: " + amount);
        }
    }
    
    public void withdraw(int amount) {
        if (amount >= 0 && _balance - amount >= 0) {
            _balance -= amount;
            System.out.println("Withdrawn: " + amount + " Balance: " + _balance);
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

    protected abstract class BankTransaction implements Transaction, Serializable {

        protected int _amount;
        
        public BankTransaction(int amount) {
            _amount = amount;
        }
        
        public void executeOn(Object businessSystem) {
            executeOnBank((PositiveBank) businessSystem);
        }

        protected abstract void executeOnBank(PositiveBank bank)
                throws NoYouDontException;
    }

    
    public class DepositTransaction extends BankTransaction {
        private static final long serialVersionUID = -1043125873647840011L;

        public DepositTransaction(int amount) {
            super(amount);
        }
        
        protected void executeOnBank(PositiveBank bank) {
            bank.deposit(_amount);
        }
    }

    public class WithdrawTransaction extends BankTransaction {
        private static final long serialVersionUID = -1457861497463047072L;

        public WithdrawTransaction(int amount) {
            super(amount);
        }
        
        protected void executeOnBank(PositiveBank bank) {
            bank.withdraw(_amount);
        }
    }
}
