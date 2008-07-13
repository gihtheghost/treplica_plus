/**
 * 
 */
package br.unicamp.treplica;

import br.unicamp.treplica.TreplicaException;

/**
 * @author Luiz Eduardo Buzato
 *
 */
public class NoSuchElementException extends TreplicaException {
	
	private static final long serialVersionUID = -3203204009196182422L;

	public NoSuchElementException() {
		super();
	}
	
	public NoSuchElementException(String message) {
		super(message);
	}
	
	public NoSuchElementException(String message, Throwable cause) {
		super(message, cause);
	}
	
	public NoSuchElementException(Throwable cause) {
		super(cause);
	}

}
