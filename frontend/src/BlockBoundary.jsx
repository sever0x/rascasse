import {Component} from 'react';

/**
 * Catches an error thrown while one block renders, so the block shows a notice and the rest of the
 * dashboard goes on. Without it React unmounts the whole page on the first error in any block.
 *
 * "Reload panel" renders the block again from the current data. An error that comes back on every
 * render shows the notice again; nothing retries on its own.
 */
export default class BlockBoundary extends Component {
	constructor(props) {
		super(props);
		this.state = {error: null};
	}

	static getDerivedStateFromError(error) {
		return {error};
	}

	componentDidCatch(error, info) {
		console.error(`Panel "${this.props.title}" failed`, error, info.componentStack);
	}

	render() {
		if (this.state.error === null) {
			return this.props.children;
		}
		return (
			<div className="block-failed" role="alert">
				<span className="block-failed-title">This panel failed</span>
				<span className="block-failed-message">{String(this.state.error?.message ?? this.state.error)}</span>
				<button type="button" className="btn btn-small" onClick={() => this.setState({error: null})}>
					Reload panel
				</button>
			</div>
		);
	}
}
