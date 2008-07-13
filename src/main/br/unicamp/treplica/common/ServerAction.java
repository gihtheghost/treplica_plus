/**
 * 
 */
package br.unicamp.treplica.common;

/**
 * @author Luiz Eduardo Buzato
 *
 */

public enum ServerAction {

	WRITE_CHANGE(1), WRITE_CHECKPOINT(2), 
	LOAD_LAST_CHECKPOINT(3), LOAD_CHANGE_BLOCKS(4), INIT(5), WAITING(6);

	private final int value;

	ServerAction(int value) {
		this.value = value;
	}

	public int value() {
		return value;
	}

}
