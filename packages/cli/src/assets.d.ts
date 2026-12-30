declare module "*.jpg" {
	/** Path of the file: absolute from source and compiled binaries, relative to the bundle in `dist`. */
	const path: string;
	export default path;
}
