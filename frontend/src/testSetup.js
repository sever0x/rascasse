// jsdom answers every media query with "no match", which puts the dashboard in its phone layout.
// The tests run as a desktop screen this wide; a test of another layout stubs matchMedia itself.
const SCREEN_WIDTH = 1280;

function matches(query) {
	const min = /min-width:\s*([\d.]+)px/.exec(query);
	const max = /max-width:\s*([\d.]+)px/.exec(query);
	return (!min || SCREEN_WIDTH >= Number(min[1])) && (!max || SCREEN_WIDTH <= Number(max[1]));
}

window.matchMedia = query => ({
	matches: matches(query),
	media: query,
	onchange: null,
	addEventListener: () => {},
	removeEventListener: () => {},
	addListener: () => {},
	removeListener: () => {},
	dispatchEvent: () => false
});
